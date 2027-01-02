//! Enable the native hub log, or join an already bootstrapped hub.

use super::*;
use tokio::time::{timeout_at, Instant};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnableParams {
    #[serde(default)]
    without_agents: bool,
    #[serde(default)]
    only_if_empty: bool,
}

pub(super) fn refresh(health: &HealthGauges, store: &RegistryStore) {
    if let Ok(status) = store.identity_log_status() {
        refresh_status(health, &status);
    }
}

pub(super) fn refresh_status(health: &HealthGauges, status: &entorhinal_core::IdentityLogStatus) {
    health.log_mode.store(
        match status.state.as_str() {
            "enabling" => 1,
            "enabled" => 3,
            _ => 0,
        },
        Ordering::Relaxed,
    );
    health
        .log_applied
        .store(status.last_applied_position, Ordering::Relaxed);
    health
        .log_head
        .store(status.last_seen_head, Ordering::Relaxed);
    health
        .log_pending
        .store(status.pending_write_count, Ordering::Relaxed);
}

pub(super) fn status_state(health: &HealthGauges) -> &'static str {
    let mode = health.log_mode.load(Ordering::Relaxed);
    match health.hub_switch_state.load(Ordering::Relaxed) {
        // The background check found an empty hub and nobody had turned sharing
        // on yet. An accepted enable outdates that answer before the next check
        // runs, and Setup must not take it for a failed enable.
        1 if mode == 0 => return "hub_switch_waiting",
        2 => return "hub_migration_mismatch",
        _ => (),
    }
    if mode == 1 {
        return "enabling";
    }
    let error = health.log_state.load(Ordering::Relaxed);
    if error != 0 {
        return shared_write::health_state(error);
    }
    if mode == 3 {
        "enabled"
    } else {
        "disabled"
    }
}

fn error_name(code: u64) -> Option<&'static str> {
    match code {
        0 => None,
        9 => Some("engram_outcome_unknown"),
        _ => Some(shared_write::health_state(code)),
    }
}
pub(super) fn last_error(health: &HealthGauges) -> Option<&'static str> {
    error_name(health.log_error.load(Ordering::Relaxed))
}
pub(super) fn last_error_at(health: &HealthGauges) -> Option<i64> {
    let time = health.log_error_at.load(Ordering::Relaxed);
    (time != 0).then_some(time)
}
fn record_error(health: &HealthGauges, error: &HandlerError) {
    let code = match error.code.as_str() {
        "identity_log_invariant" => 3,
        "identity_log_stalled" => health.log_state.load(Ordering::Relaxed),
        _ => return,
    };
    health.log_error.store(code, Ordering::Relaxed);
    health.log_error_at.store(unix_millis(), Ordering::Relaxed);
}

impl ProjectsHandler {
    pub(super) async fn enable_log(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit("identity_log.enable", key)?;
        let params: EnableParams = serde_json::from_value(params)
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let switch = self.hub_switch.as_ref().ok_or_else(|| {
            HandlerError::new("hub_not_ready", "hub identity log is not available")
        })?;
        // Kept until the status below is read, so that another writer cannot
        // refresh the same health values in between.
        let mut writer = None;
        // Hub snapshot recovery is large; other requests share the RPC dispatcher.
        let result = Box::pin(self.enable_hub(switch, &params, key, received, &mut writer)).await;
        if let Err(error) = &result {
            record_error(&self.health, error);
        }
        let health = self.health.clone();
        let (status, installed) = self
            .served_hub_sql()
            .run(
                Instant::now() + Duration::from_secs(3),
                "identity_log_status",
                move |store| {
                    let status = store.identity_log_status()?;
                    refresh_status(&health, &status);
                    health
                        .generation
                        .fetch_max(store.generation()?, Ordering::Relaxed);
                    Ok((status, store.hub_log_base()?.is_some()))
                },
            )
            .await?;
        self.commits.notify_waiters();
        result?;
        if installed || self.health.origin.daemon_id().is_some() {
            self.catch_up_wake.notify_one();
        }
        self.encode_identity_log_status(status)
    }

    /// Reads the store and the hub twice. The first read decides whether to
    /// prompt, and holds no writer lock, because the prompt can stay open for
    /// minutes and would block every other shared write. The second read, under
    /// the lock, decides what to write: the registry, a saved plan or the hub
    /// log may have changed while the prompt was open.
    async fn enable_hub(
        &self,
        switch: &hub_switch::Switch,
        params: &EnableParams,
        key: RouteKey,
        received: Instant,
        writer: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<(), HandlerError> {
        let runtime = hub_switch::Runtime::new(self);
        let mut deadline = received + super::catch_up::READ_DEADLINE;
        // A brand-new computer starts its registry without a second prompt,
        // because setup's own confirmation already covers it. The case is
        // narrow: no saved plan, an empty hub log (head 0) and no project,
        // workspace or agent here, so starting shares or loses nothing. Any
        // other start keeps the presence prompt; joining an existing log never
        // prompts.
        let first = next_step(switch, &runtime, params, deadline).await?;
        let confirmation = if matches!(first, Step::Start { empty: false }) {
            let confirmation = self.confirm_enable(key, received).await?;
            deadline = Instant::now() + super::catch_up::READ_DEADLINE;
            Some(confirmation)
        } else {
            None
        };
        *writer = Some(
            timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| {
                    HandlerError::new("identity_log_contended", "writer lock deadline expired")
                })?,
        );
        if let Some(confirmation) = &confirmation {
            let closed = *confirmation.cancelled.borrow();
            if closed || !self.route_admissions().contains_key(&key) {
                return Err(agent_ops::OperatorConfirmError::Declined.into());
            }
        }
        match next_step(switch, &runtime, params, deadline).await? {
            Step::Installed => Ok(()),
            Step::Finish => switch.finish(&runtime, deadline).await,
            // Something was registered after the first read found nothing, so
            // nobody has confirmed sharing it.
            Step::Start { empty: false } if confirmation.is_none() => Err(needs_confirmation()),
            Step::Start { .. } => {
                switch.prepare_enable(&runtime, deadline).await?;
                self.catch_up_wake.notify_one();
                switch.finish(&runtime, deadline).await
            }
        }
    }

    async fn confirm_enable(
        &self,
        key: RouteKey,
        received: Instant,
    ) -> Result<agent_ops::ConfirmationGuard, HandlerError> {
        let mut confirmation = agent_ops::ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(agent_ops::OperatorConfirmError::Declined.into());
        }
        let summary =
            "Start syncing this computer's Fonsos and projects with your other computers?";
        tokio::select! {
            biased;
            _ = confirmation.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
            result = timeout_at(received + shared_write::OPERATOR_BOUND, self.operator_confirmer.confirm_operator(summary, key)) => {
                result.map_err(|_| HandlerError::from(agent_ops::OperatorConfirmError::Declined))??;
            }
        }
        Ok(confirmation)
    }
}

/// What enabling the shared log still has to do on this computer.
enum Step {
    /// The hub log is already installed here.
    Installed,
    /// Publish the saved plan, or join a hub log that already has entries.
    Finish,
    /// Start a new log from this registry; `empty` when it holds nothing yet.
    Start { empty: bool },
}

async fn next_step(
    switch: &hub_switch::Switch,
    runtime: &hub_switch::Runtime,
    params: &EnableParams,
    deadline: Instant,
) -> Result<Step, HandlerError> {
    let sql = &runtime.sql;
    let (installed, planned) = sql
        .run(deadline, "hub_enable_state", |store| {
            Ok((
                store.hub_log_base()?.is_some(),
                store.hub_enable_plan()?.is_some(),
            ))
        })
        .await?;
    if installed {
        return Ok(Step::Installed);
    }
    if planned || switch.head(deadline).await? > 0 {
        return Ok(Step::Finish);
    }
    let (without_agents, only_if_empty) = (params.without_agents, params.only_if_empty);
    let empty = sql
        .run(deadline, "check_enable_preconditions", move |store| {
            let empty = store.enable_registry_is_empty()?;
            // Unattended setup and upgrade retries pass only_if_empty so a
            // non-empty local registry is always left for an explicit
            // `ck projects log enable` confirmation, before preconditions
            // that depend on without_agents or agent.cutover can refuse.
            if only_if_empty && !empty {
                return Err(needs_confirmation());
            }
            store.check_enable_preconditions(0)?;
            store.check_agent_import_preconditions(without_agents)?;
            Ok(empty)
        })
        .await?;
    Ok(Step::Start { empty })
}

fn needs_confirmation() -> HandlerError {
    HandlerError::new(
        "enable_needs_confirmation",
        "local registry is not empty; run `ck projects log enable` to confirm",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_ops::{OperatorConfirmError, OperatorConfirmer},
        hub_switch::{Probe, Switch},
        sharing_baselines::{artifacts, rows, StoreFile},
    };
    use entorhinal_core::{enable_state::HubSnapshot, remote_apply::RemoteEntry};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    mod served_vectors;

    const BOX: &str = "abababababababababababababababab";
    const ROUTE: RouteKey = (73, 1);

    #[test]
    fn an_accepted_enable_outdates_the_empty_hub_answer() {
        let health = HealthGauges::default();
        health.hub_switch_state.store(1, Ordering::Relaxed);
        for (mode, state) in [(0, "hub_switch_waiting"), (1, "enabling"), (3, "enabled")] {
            health.log_mode.store(mode, Ordering::Relaxed);
            assert_eq!(status_state(&health), state);
        }
        // A registry that can't be shared stays named, also once sharing is on.
        health.hub_switch_state.store(2, Ordering::Relaxed);
        assert_eq!(status_state(&health), "hub_migration_mismatch");
    }

    #[derive(Default)]
    struct PromptSpy(AtomicUsize);

    #[async_trait::async_trait]
    impl OperatorConfirmer for PromptSpy {
        async fn confirm_operator(
            &self,
            summary: &str,
            route: RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            assert_eq!(
                summary,
                "Start syncing this computer's Fonsos and projects with your other computers?"
            );
            assert_eq!(route, ROUTE);
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct InstallProbe {
        store: RegistryStore,
        head: u64,
        transfers: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Probe for InstallProbe {
        fn activate(&self) {}

        async fn head(&self, _: Instant) -> Result<u64, HandlerError> {
            Ok(self.head)
        }

        async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
            Ok(BOX.into())
        }

        async fn transfer_snapshot(
            &self,
            image: Option<&HubSnapshot>,
            _: Instant,
        ) -> Option<Result<bool, HandlerError>> {
            self.transfers.fetch_add(1, Ordering::SeqCst);
            let Some(snapshot) = image else {
                return Some(Ok(false));
            };
            let preimage = match snapshot.preimage() {
                Ok(preimage) => preimage,
                Err(error) => return Some(Err(error.into())),
            };
            let part = RemoteEntry {
                position: snapshot.engram_through + 1,
                entry_id: "01".repeat(16),
                author: BOX.into(),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: 1,
                kind: "snapshot".into(),
                entry: preimage.into_bytes(),
            };
            Some(
                self.store
                    .install_hub_snapshot(snapshot, &[(part, 0)], BOX)
                    .map(|_| true)
                    .map_err(HandlerError::from),
            )
        }
    }

    struct Machine {
        handler: ProjectsHandler,
        store: RegistryStore,
        prompts: Arc<PromptSpy>,
        transfers: Arc<AtomicUsize>,
    }

    impl Machine {
        fn new(store: RegistryStore, head: u64) -> Self {
            let mut handler = ProjectsHandler::with_runtime(BOX.into(), || 700);
            let prompts = Arc::new(PromptSpy::default());
            handler.operator_confirmer = prompts.clone();
            *handler.store.lock().unwrap() = Some(store.clone());
            handler.route_admissions().insert(
                ROUTE,
                RouteAdmission {
                    principal: Some(Principal::Direct),
                    ..Default::default()
                },
            );
            let transfers = Arc::new(AtomicUsize::new(0));
            handler.hub_switch = Some(Switch::with_probe(Arc::new(InstallProbe {
                store: store.clone(),
                head,
                transfers: transfers.clone(),
            })));
            Self {
                handler,
                store,
                prompts,
                transfers,
            }
        }

        fn prompt_count(&self) -> usize {
            self.prompts.0.load(Ordering::SeqCst)
        }

        fn transfer_count(&self) -> usize {
            self.transfers.load(Ordering::SeqCst)
        }

        async fn enable(&self, params: Value) -> Result<Value, (String, String)> {
            let body =
                serde_json::to_vec(&json!({"method": "identity_log.enable", "params": params}))
                    .unwrap();
            match self.handler.handle_served_request(&body, ROUTE).await {
                HandlerOutcome::Response(bytes) => {
                    let value: Value = serde_json::from_slice(&bytes).unwrap();
                    Ok(value["result"].clone())
                }
                HandlerOutcome::Error { code, message }
                | HandlerOutcome::ErrorWithDetail { code, message, .. } => Err((code, message)),
                outcome => panic!("unexpected identity_log.enable outcome: {outcome:?}"),
            }
        }
    }

    fn mark_cutover(store: &RegistryStore) {
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
    }

    fn add_project(store: &RegistryStore) {
        store
            .apply_entry("fixture.project", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO project(project_id,name) VALUES('pj-only-if-empty','Only if empty')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn add_fonso(store: &RegistryStore) {
        store
            .apply_entry("fixture.agent", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,labels_json,created_at_ms,updated_at_ms)
                     VALUES('agent_0000000000000001','Ada','helper','assistant','[]',0,0)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms)
                     VALUES('agent_0000000000000001','assistant','global','ada','Ada',0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn stored_tables(file: &StoreFile) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
        let conn = file.read();
        (
            rows(&conn, "SELECT * FROM registry_journal ORDER BY seq"),
            rows(&conn, "SELECT * FROM identity_log_state"),
        )
    }

    async fn assert_refused_unchanged(machine: &Machine, file: &StoreFile, params: Value) {
        let generation = machine.store.generation().unwrap();
        let tables = stored_tables(file);
        let (code, message) = machine.enable(params).await.unwrap_err();
        assert_eq!(code, "enable_needs_confirmation");
        assert_eq!(
            message,
            "local registry is not empty; run `ck projects log enable` to confirm"
        );
        assert_eq!(machine.prompt_count(), 0, "refusal must not prompt");
        assert_eq!(machine.transfer_count(), 0, "refusal must not transfer");
        assert!(machine.handler.confirmation_slot.lock().unwrap().is_none());
        assert_eq!(
            machine.store.identity_log_status().unwrap().state,
            "disabled"
        );
        assert!(machine.store.hub_log_base().unwrap().is_none());
        assert!(machine.store.hub_enable_plan().unwrap().is_none());
        assert_eq!(machine.store.generation().unwrap(), generation);
        assert_eq!(
            stored_tables(file),
            tables,
            "store tables and journal must be unchanged"
        );
    }

    /// Approves the prompt after checking that another shared write could run
    /// while it is open, then makes the change that such a write would make.
    struct WriteDuringPrompt<F> {
        writer: Arc<tokio::sync::Mutex<()>>,
        change: F,
        prompts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl<F: Fn() + Send + Sync> OperatorConfirmer for WriteDuringPrompt<F> {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            let _writer = self
                .writer
                .try_lock()
                .expect("the open prompt must not hold the registry writer lock");
            (self.change)();
            self.prompts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn change_during_prompt<F: Fn() + Send + Sync + 'static>(
        machine: &mut Machine,
        change: F,
    ) -> Arc<WriteDuringPrompt<F>> {
        let confirmer = Arc::new(WriteDuringPrompt {
            writer: machine.handler.writer.clone(),
            change,
            prompts: AtomicUsize::new(0),
        });
        machine.handler.operator_confirmer = confirmer.clone();
        confirmer
    }

    #[tokio::test]
    async fn enable_prompt_leaves_other_writes_free_and_shares_what_they_added() {
        let file = StoreFile::new("enable-prompt-writer-free");
        let store = file.open();
        mark_cutover(&store);
        add_project(&store);
        let mut machine = Machine::new(store.clone(), 0);
        let confirmer = change_during_prompt(&mut machine, {
            let store = store.clone();
            move || {
                store
                    .apply_entry("fixture.workspace", "{}", "test", None, |tx| {
                        tx.execute(
                            "INSERT INTO workspace(workspace_id,name,created_at,updated_at) VALUES('W','Work',0,0)",
                            [],
                        )?;
                        Ok(())
                    })
                    .unwrap();
            }
        });
        let enabled = machine.enable(json!({})).await.unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(confirmer.prompts.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.installed_hub_snapshot().unwrap().tables["workspace"].len(),
            1
        );
        assert!(machine.handler.writer.try_lock().is_ok());
        assert!(machine.handler.confirmation_slot.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn enable_checks_the_registry_again_after_the_prompt() {
        // The call says there are no Fonsos to import, but one is imported
        // while the prompt is open.
        let file = StoreFile::new("enable-prompt-recheck-fonso");
        let store = file.open();
        add_project(&store);
        let mut machine = Machine::new(store.clone(), 0);
        change_during_prompt(&mut machine, {
            let store = store.clone();
            move || {
                mark_cutover(&store);
                add_fonso(&store);
            }
        });
        let (code, _) = machine
            .enable(json!({"without_agents": true}))
            .await
            .unwrap_err();
        assert_eq!(code, "invalid_request");
        assert_eq!(machine.transfer_count(), 0);
        assert!(store.hub_enable_plan().unwrap().is_none());
        assert_eq!(store.identity_log_status().unwrap().state, "disabled");
        drop(machine);

        // Another call saves a plan while the prompt is open. That plan is
        // published, not a second capture of the registry.
        let file = StoreFile::new("enable-prompt-recheck-plan");
        let store = file.open();
        mark_cutover(&store);
        add_project(&store);
        let enable_id = "cd".repeat(16);
        let mut machine = Machine::new(store.clone(), 0);
        change_during_prompt(&mut machine, {
            let (store, enable_id) = (store.clone(), enable_id.clone());
            move || store.begin_hub_enable(&enable_id, BOX).unwrap()
        });
        let enabled = machine.enable(json!({})).await.unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(
            store.installed_hub_snapshot().unwrap().migration_id,
            enable_id
        );
    }

    #[tokio::test]
    async fn enable_only_if_empty_refuses_nonempty_project_without_prompt_or_change() {
        // Without an agent.cutover marker, without_agents lets a project-only
        // registry reach the non-empty check.
        let project_only = StoreFile::new("enable-only-if-empty-project-only");
        let store = project_only.open();
        add_project(&store);
        let machine = Machine::new(store, 0);
        assert_refused_unchanged(
            &machine,
            &project_only,
            json!({"only_if_empty": true, "without_agents": true}),
        )
        .await;
        drop(machine);

        // With agent.cutover, only_if_empty alone is enough.
        let cutover = StoreFile::new("enable-only-if-empty-project-cutover");
        let store = cutover.open();
        mark_cutover(&store);
        add_project(&store);
        let machine = Machine::new(store, 0);
        assert_refused_unchanged(&machine, &cutover, json!({"only_if_empty": true})).await;

        // Omitting only_if_empty defaults to false: the same registry prompts
        // and enables normally afterwards.
        let enabled = machine.enable(json!({})).await.unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(machine.prompt_count(), 1);
        assert_eq!(machine.transfer_count(), 1);
        assert_eq!(
            machine.store.identity_log_status().unwrap().state,
            "enabled"
        );
    }

    #[tokio::test]
    async fn enable_only_if_empty_refuses_fonso_registry_without_prompt_or_change() {
        let file = StoreFile::new("enable-only-if-empty-fonso");
        let store = file.open();
        mark_cutover(&store);
        add_fonso(&store);
        let machine = Machine::new(store, 0);
        assert_refused_unchanged(&machine, &file, json!({"only_if_empty": true})).await;
    }

    #[tokio::test]
    async fn enable_only_if_empty_refuses_fonso_without_agents_before_preconditions() {
        // ck setup and ck upgrade pass without_agents: true alongside
        // only_if_empty: true. A local agent (Fonso) and the agent-import marker
        // (agent.cutover) must still refuse with enable_needs_confirmation before
        // check_agent_import_preconditions can return invalid_request.
        let file = StoreFile::new("enable-only-if-empty-fonso-without-agents");
        let store = file.open();
        mark_cutover(&store);
        add_fonso(&store);
        let machine = Machine::new(store, 0);
        assert_refused_unchanged(
            &machine,
            &file,
            json!({"without_agents": true, "only_if_empty": true}),
        )
        .await;
        drop(machine);

        // Agents without the agent-import marker (agent.cutover) likewise refuse
        // before check_enable_preconditions can return authority_not_cut_over.
        let unmarked = StoreFile::new("enable-only-if-empty-fonso-unmarked");
        let store = unmarked.open();
        add_fonso(&store);
        let machine = Machine::new(store, 0);
        assert_refused_unchanged(
            &machine,
            &unmarked,
            json!({"without_agents": true, "only_if_empty": true}),
        )
        .await;
        assert_refused_unchanged(&machine, &unmarked, json!({"only_if_empty": true})).await;
    }

    #[tokio::test]
    async fn enable_only_if_empty_enables_empty_registry_without_prompt() {
        let file = StoreFile::new("enable-only-if-empty-empty-registry");
        let store = file.open();
        mark_cutover(&store);
        assert!(store.enable_registry_is_empty().unwrap());
        assert_eq!(store.identity_log_status().unwrap().state, "disabled");
        let machine = Machine::new(store.clone(), 0);
        let enabled = machine
            .enable(json!({"only_if_empty": true}))
            .await
            .unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(machine.prompt_count(), 0);
        assert_eq!(machine.transfer_count(), 1);
        assert_eq!(store.identity_log_status().unwrap().state, "enabled");
        assert_eq!(store.hub_log_base().unwrap(), Some(0));
    }

    #[tokio::test]
    async fn enable_only_if_empty_already_enabled_is_idempotent_without_prompt() {
        let file = StoreFile::copy(&artifacts().join("native-installed.db"));
        let store = file.open();
        assert_eq!(store.identity_log_status().unwrap().state, "enabled");
        let generation = store.generation().unwrap();
        let machine = Machine::new(store.clone(), 0);
        let enabled = machine
            .enable(json!({"only_if_empty": true}))
            .await
            .unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(machine.prompt_count(), 0);
        assert_eq!(machine.transfer_count(), 0);
        assert_eq!(store.identity_log_status().unwrap().state, "enabled");
        assert_eq!(store.generation().unwrap(), generation);
    }

    #[tokio::test]
    async fn enable_only_if_empty_resumes_saved_plan_without_prompt() {
        let file = StoreFile::new("enable-only-if-empty-saved-plan");
        let store = file.open();
        mark_cutover(&store);
        add_project(&store);
        let enable_id = "cd".repeat(16);
        store.begin_hub_enable(&enable_id, BOX).unwrap();
        assert_eq!(store.identity_log_status().unwrap().state, "enabling");
        assert!(store.hub_enable_plan().unwrap().is_some());

        let machine = Machine::new(store.clone(), 0);
        let enabled = machine
            .enable(json!({"only_if_empty": true}))
            .await
            .unwrap();
        assert_eq!(enabled["state"], "enabled");
        assert_eq!(machine.prompt_count(), 0);
        assert!(store.hub_enable_plan().unwrap().is_none());
        assert_eq!(
            store.installed_hub_snapshot().unwrap().migration_id,
            enable_id,
            "resume must publish the saved plan, not a fresh capture"
        );
        assert_eq!(store.hub_log_base().unwrap(), Some(0));
        assert_eq!(store.identity_log_status().unwrap().state, "enabled");
    }

    #[tokio::test]
    async fn enable_only_if_empty_keeps_head_join_and_param_rules_unchanged() {
        let file = StoreFile::new("enable-only-if-empty-head-join");
        let store = file.open();
        add_project(&store);
        let machine = Machine::new(store, 1);

        // Joining a non-empty hub takes the head > 0 branch before only_if_empty,
        // and never prompts.
        let (code, _) = machine
            .enable(json!({"only_if_empty": true}))
            .await
            .unwrap_err();
        assert_eq!(code, "join_requires_empty_registry");
        assert_eq!(machine.prompt_count(), 0);

        for params in [
            json!({"only_if_empty": "yes"}),
            json!({"only_if_empty": true, "extra": true}),
        ] {
            let (code, _) = machine.enable(params).await.unwrap_err();
            assert_eq!(code, "invalid_request");
        }
        assert_eq!(machine.prompt_count(), 0);
        assert_eq!(
            machine.store.identity_log_status().unwrap().state,
            "disabled"
        );
    }
}
