//! Startup provenance and the operator-only recovery path. Health reads only
//! immutable ids and an atomic flag, never the store or its mutex.
use super::*;
use std::sync::OnceLock;

pub(super) const ADOPT: &str = "store.adopt";
pub(super) const FOREIGN_MESSAGE: &str =
    "This database comes from another computer. You can read it here, but nothing can be changed yet.";

#[derive(Default)]
pub(super) struct Origin {
    daemon: OnceLock<Option<String>>,
    store: OnceLock<Option<String>>,
    foreign: AtomicBool,
    resume_pending: AtomicBool,
}
impl Origin {
    pub(super) fn metrics(&self, mut metrics: Value) -> Value {
        metrics["storeOrigin"] = json!(self.label());
        metrics["storeMachineId"] = json!(self.store_id());
        metrics["daemonMachineId"] = json!(self.daemon_id());
        metrics
    }
    pub(super) fn set_daemon(&self, id: Option<String>) {
        let _ = self.daemon.set(id);
    }
    pub(super) fn daemon_id(&self) -> Option<&str> {
        self.daemon.get().and_then(|id| id.as_deref())
    }
    pub(super) fn store_id(&self) -> Option<&str> {
        if self.store.get().is_some() && !self.is_foreign() && self.daemon_id().is_some() {
            self.daemon_id()
        } else {
            self.store.get().and_then(|id| id.as_deref())
        }
    }
    pub(super) fn is_foreign(&self) -> bool {
        self.foreign.load(Ordering::Acquire)
    }
    pub(super) fn label(&self) -> &'static str {
        if self.daemon_id().is_none() {
            "unchecked"
        } else if self.is_foreign() {
            "foreign"
        } else {
            "this_machine"
        }
    }
    pub(super) fn check(
        &self,
        store: &RegistryStore,
    ) -> Result<(), crate::store_open::OpenFailure> {
        let id = store
            .check_store_origin(self.daemon_id(), unix_millis())
            .map_err(|error| {
                crate::store_open::OpenFailure::from_open("checking store origin", error)
            })?;
        let _ = self.store.set(id);
        self.foreign.store(store.is_foreign(), Ordering::Release);
        if self.daemon_id().is_none() {
            tracing::warn!(target: "store", "daemon supplied no machine id; store origin unchecked");
        }
        Ok(())
    }
}

fn adoption_summary(sharing: bool, projects: i64, fonsos: i64) -> String {
    let mut summary = "Use the copied database on this computer? ".to_owned();
    let counted = |count, singular, plural| match count {
        0 => None,
        1 => Some(format!("1 {singular}")),
        _ => Some(format!("{count} {plural}")),
    };
    let projects_text = counted(projects, "project", "projects");
    if sharing {
        let subjects = [projects_text, counted(fonsos, "Fonso", "Fonsos")]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if !subjects.is_empty() {
            let verb = if (projects, fonsos) == (1, 0) || (projects, fonsos) == (0, 1) {
                "comes"
            } else {
                "come"
            };
            summary.push_str(&format!(
                "{} {verb} back from your shared list. ",
                subjects.join(" and ")
            ));
        }
        summary
            .push_str("Folder links, approvals and permissions of the other computer are removed.");
    } else {
        if let Some(subject) = projects_text {
            let verb = if projects == 1 { "stays" } else { "stay" };
            summary.push_str(&format!("{subject} {verb}. "));
        }
        summary
            .push_str("Folder links' approvals and permissions of the other computer are removed.");
    }
    summary
}

fn shared_list_not_reached() -> HandlerError {
    use cortexkit_causes::{Cause, Group};
    let code = "shared_list_not_reached";
    HandlerError {
        code: code.into(),
        message: "This database shared its projects and Fonsos with other computers, and none of them can be reached. Nothing was changed. Connect this computer with one of them first, or bring your backup back.".into(),
        detail: Some(json!({"causes": [Cause::new(code, Group::WAIT).with_module(MODULE_ID)]})),
    }
}

impl ProjectsHandler {
    pub(super) fn resume_after_store_adoption(&self) {
        if !self
            .health
            .origin
            .resume_pending
            .swap(false, Ordering::AcqRel)
        {
            return;
        }
        self.health.fence.set(
            self.store
                .lock()
                .unwrap()
                .as_ref()
                .and_then(RegistryStore::fence),
        );
        self.watches.resync_all();
        self.commits.notify_waiters();
        self.start_replacement_watch();
        self.start_catch_up();
        self.start_catalog_poll();
        self.start_catalog_install_target();
        self.start_move_driver();
        self.move_wake.notify_one();
        self.catalog_poll_wake.notify_one();
        self.start_session_upkeep();
        self.start_mail_sync();
        self.start_head_handover();
        self.move_wake.hub_changed();
        self.start_project_folder_recovery();
        #[cfg(not(test))]
        {
            self.start_folder_presence();
            self.start_member_name_sync();
            self.start_bus_changes();
            self.start_liveness_bus();
            self.start_grant_revokes();
            self.start_device_removed();
        }
        if let Ok(store) = self.with_store(|s| Ok(s.clone())) {
            crate::catalog_builtin::start(
                store.clone(),
                &self.catalog_sql,
                self.health.catalog.builtin_root_unavailable.clone(),
            );
            catalog_seed::start(store, &self.catalog_sql);
        }
    }
    /// One refusal for every persistent mutation, including consent-backed tool
    /// writes that intentionally bypass principal-based write authorization.
    pub(super) fn admit_store_write(&self) -> Result<(), HandlerError> {
        if self.health.store_refusal.damaged() {
            return Err(crate::store_damage::refusal());
        }
        if self.health.origin.is_foreign() {
            return Err(HandlerError {
                code: "store_from_another_machine".into(),
                message: FOREIGN_MESSAGE.into(),
                detail: Some(
                    json!({"storeMachineId":self.health.origin.store_id(),"daemonMachineId":self.health.origin.daemon_id()}),
                ),
            });
        }
        Ok(())
    }
    pub(super) fn admit_store_method(&self, method: &str) -> Result<(), HandlerError> {
        if self.health.store_refusal.damaged() && crate::store_damage::needs_store(method) {
            return Err(crate::store_damage::refusal());
        }
        if method != ADOPT
            && (MUTATING_METHODS.contains(&method)
                || crate::hub_recovery::METHODS.contains(&method)
                || (cortexkit_role_agent_data::REQUIRED_OPS.contains(&method)
                    && !matches!(
                        method,
                        "agent_data.describe" | "agent_data.busy" | "agent_data.status"
                    )))
        {
            self.admit_store_write()?;
            if crate::rest_ops::needs_active_computer(method) {
                self.require_unfenced()?;
            }
        }
        Ok(())
    }

    async fn prove_shared_list(
        &self,
        store: &RegistryStore,
        deadline: tokio::time::Instant,
    ) -> Result<(), HandlerError> {
        let local = store.hub_log_wire(1)?.ok_or_else(shared_list_not_reached)?;
        let switch = self
            .hub_switch
            .as_ref()
            .ok_or_else(shared_list_not_reached)?;
        // A foreign store must not follow the log. Read directly from the
        // connected hub without installing a follower or using cached entries.
        match tokio::time::timeout_at(deadline, switch.first_log_entry(deadline)).await {
            Ok(Ok(Some(first))) if first == local => Ok(()),
            _ => Err(shared_list_not_reached()),
        }
    }

    pub(super) async fn adopt_store(
        &self,
        params: Value,
        key: RouteKey,
        received: tokio::time::Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        if !matches!(admission.principal, Some(Principal::Direct)) || !admission.is_unscoped_local()
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "store adoption requires an unscoped Direct operator",
            ));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            #[serde(default)]
            same_machine: bool,
        }
        let request: Request = serde_json::from_value(params).map_err(invalid_params)?;
        if !self.health.origin.is_foreign() {
            return Err(HandlerError::new(
                "store_not_foreign",
                "store does not belong to another machine",
            ));
        }
        let daemon = self
            .health
            .origin
            .daemon_id()
            .expect("foreign requires daemon id");
        let store = self.with_store(|s| Ok(s.clone()))?;
        let deadline = received + crate::shared_write::OPERATOR_BOUND;
        let same_machine = request.same_machine;
        let sharing = !same_machine && store.identity_log_status()?.state != "disabled";
        let summary = if same_machine {
            "Use this database on this computer again? Nothing is removed.".to_owned()
        } else {
            if sharing {
                self.prove_shared_list(&store, received + crate::catch_up::READ_DEADLINE)
                    .await?;
            }
            let (projects, fonsos) = store.adoption_counts()?;
            adoption_summary(sharing, projects, fonsos)
        };
        let mut guard = agent_ops::ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.health.origin.is_foreign() {
            return Err(HandlerError::new(
                "store_not_foreign",
                "store was already adopted",
            ));
        }
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
            result = tokio::time::timeout_at(deadline, self.operator_confirmer.confirm_operator(&summary, key)) => {
                result.map_err(|_| HandlerError::from(agent_ops::OperatorConfirmError::Declined))??;
            }
        }
        let writer = tokio::time::timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| HandlerError::from(agent_ops::OperatorConfirmError::Declined))?;
        if *guard.cancelled.borrow()
            || !self.route_admissions().contains_key(&key)
            || tokio::time::Instant::now() >= deadline
        {
            return Err(agent_ops::OperatorConfirmError::Declined.into());
        }
        if !self.health.origin.is_foreign() {
            return Err(HandlerError::new(
                "store_not_foreign",
                "store was already adopted",
            ));
        }
        let store = self.with_store(|s| Ok(s.clone()))?;
        if sharing {
            self.prove_shared_list(
                &store,
                deadline.min(tokio::time::Instant::now() + crate::catch_up::READ_DEADLINE),
            )
            .await?;
            if *guard.cancelled.borrow()
                || !self.route_admissions().contains_key(&key)
                || tokio::time::Instant::now() >= deadline
            {
                return Err(agent_ops::OperatorConfirmError::Declined.into());
            }
        }
        let id = daemon.to_owned();
        let now = (self.clock)();
        let worker_store = store.clone();
        let health = self.health.clone();
        tokio::task::spawn_blocking(move || {
            // A cancelled response must not release write exclusion or leave
            // health foreign after the transaction has committed adoption.
            let _writer = writer;
            worker_store.adopt_store(&id, same_machine, now)?;
            health
                .catalog
                .refresh_default_install_failures(&worker_store);
            enable::refresh(&health, &worker_store);
            health
                .generation
                .store(worker_store.generation().unwrap_or(0), Ordering::Relaxed);
            health.origin.foreign.store(false, Ordering::Release);
            health.origin.resume_pending.store(true, Ordering::Release);
            Ok::<_, RegistryError>(())
        })
        .await
        .map_err(|e| HandlerError::new("storage_error", e.to_string()))?
        .map_err(HandlerError::from)?;
        self.resume_after_store_adoption();
        encode_result(json!({"storeOrigin":"this_machine","sameMachine":same_machine}))
    }
}

#[cfg(test)]
#[path = "store_origin_tests.rs"]
mod tests;

#[cfg(test)]
mod resume_tests {
    use super::*;
    use crate::catalog_install_target::{InstallWorkerEvent, INSTALL_WORKER_EVENTS};

    /// A foreign store starts no install worker, so adoption has to: otherwise
    /// installed packages stay unprepared here until the module restarts.
    #[tokio::test]
    async fn adopting_a_store_starts_the_install_worker() {
        const DIRECT: RouteKey = (70, 1);
        let (dir, descriptor) = crate::tests::scratch_descriptor("adopted-install-worker");
        let store = RegistryStore::open(&descriptor).unwrap();
        store.check_store_origin(Some(&"1".repeat(32)), 1).unwrap();
        drop(store);
        let mut handler = ProjectsHandler::with_runtime("origin".into(), || 3);
        handler.operator_confirmer = Arc::new(agent_ops::tests::Yes);
        handler.route_admissions().insert(
            DIRECT,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let mut ack = crate::tests::hello_ack(&descriptor);
        ack.machine_id = Some(serde_json::from_value(json!("2".repeat(32))).unwrap());
        handler.on_hello_ack(&ack).await;
        let running = || {
            let tasks = handler.catalog_agent.tasks.lock().unwrap();
            tasks.install.is_some()
        };
        assert!(handler.health.origin.is_foreign());
        assert!(!running(), "a foreign store does no install work");

        let (observed, mut events) = tokio::sync::mpsc::unbounded_channel();
        let adoption = handler.adopt_store(json!({}), DIRECT, tokio::time::Instant::now());
        INSTALL_WORKER_EVENTS
            .scope(observed, adoption)
            .await
            .unwrap();
        assert!(running(), "adoption did not start the worker");
        let pass = tokio::time::timeout(Duration::from_secs(30), events.recv())
            .await
            .expect("the worker finished a pass");
        assert!(matches!(pass, Some(InstallWorkerEvent::Waiting { .. })));

        crate::tests::stop_store_tasks(&handler).await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
