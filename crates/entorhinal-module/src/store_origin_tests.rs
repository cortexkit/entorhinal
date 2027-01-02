use super::*;
use async_trait::async_trait;
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use rusqlite::{Connection, OptionalExtension};
const OLD: &str = "11111111111111111111111111111111";
const NEW: &str = "22222222222222222222222222222222";
const DIRECT: RouteKey = (70, 1);
const CORE: RouteKey = (71, 1);
const FIRST_ENTRY: &[u8] = b"first entry of the copied store's list";

struct Fixture {
    handler: ProjectsHandler,
    descriptor: StorageDescriptor,
    dir: std::path::PathBuf,
    id: String,
}
impl Fixture {
    async fn new(recorded: Option<&str>, daemon: Option<&str>) -> Self {
        Self::with_projects(recorded, daemon, 0).await
    }

    async fn with_projects(recorded: Option<&str>, daemon: Option<&str>, projects: u64) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor("store-origin");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        let body = store.agent_mutation("agent.create",json!({"role":"assistant","workspace_id":null,"name":"Ada","tag":"assistant","request_key":"ada"}),1).unwrap();
        let id = serde_json::from_slice::<Value>(&body).unwrap()["result"]["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        // A retired Fonso keeps its row, and no question may count it.
        let body = store.agent_mutation("agent.create",json!({"role":"assistant","workspace_id":null,"name":"Bob","tag":"retired","request_key":"bob"}),1).unwrap();
        let retired =
            &serde_json::from_slice::<Value>(&body).unwrap()["result"]["agent"]["agent_id"];
        store
            .agent_mutation(
                "agent.dispose",
                json!({"agent_id":retired,"request_key":"retire-bob"}),
                1,
            )
            .unwrap();
        for i in 0..projects {
            store
                .register(entorhinal_core::RegisterRequest {
                    name: format!("Project {i}"),
                    ..Default::default()
                })
                .unwrap();
        }
        if let Some(id) = recorded {
            store.check_store_origin(Some(id), 1).unwrap();
        }
        drop(store);
        let StorageBackend::Sqlite { path } = &descriptor.backend else {
            unreachable!()
        };
        let conn = Connection::open(path).unwrap();
        conn.execute("INSERT INTO self_identity VALUES(1,?1,1)", [OLD])
            .unwrap();
        conn.execute("INSERT INTO role_gen_high_water VALUES('leader',1)", [])
            .unwrap();
        drop(conn);
        let handler = ProjectsHandler::with_runtime("origin".into(), || 3);
        for (route, principal) in [
            (DIRECT, Principal::Direct),
            (
                CORE,
                Principal::Reserved {
                    module_id: WRITER_MODULE.into(),
                },
            ),
        ] {
            handler
                .route_admissions()
                .insert(route, RouteAdmission::from_bind(Some(principal), None));
        }
        let mut ack = crate::tests::hello_ack(&descriptor);
        ack.machine_id = daemon.map(|id| serde_json::from_value(json!(id)).unwrap());
        handler.on_hello_ack(&ack).await;
        Self {
            handler,
            descriptor,
            dir,
            id,
        }
    }
    fn conn(&self) -> Connection {
        let StorageBackend::Sqlite { path } = &self.descriptor.backend else {
            unreachable!()
        };
        Connection::open(path).unwrap()
    }

    fn seed_shared_list(&self) {
        let conn = self.conn();
        conn.execute("UPDATE identity_log_state SET state='enabled'", [])
            .unwrap();
        conn.execute(
            "INSERT INTO hub_log_entry (position, bytes) VALUES (1, ?1)",
            [FIRST_ENTRY],
        )
        .unwrap();
    }
    async fn stop(self) {
        crate::tests::stop_store_tasks(&self.handler).await;
        drop(self.handler);
        std::fs::remove_dir_all(self.dir).unwrap();
    }
    async fn call(&self, method: &str, params: Value, key: RouteKey) -> HandlerOutcome {
        self.handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                key,
            )
            .await
    }
}
fn refused(outcome: HandlerOutcome, code: &str) {
    match outcome {
        HandlerOutcome::Error { code: actual, .. }
        | HandlerOutcome::ErrorWithDetail { code: actual, .. } => assert_eq!(actual, code),
        other => panic!("expected {code}, got {other:?}"),
    }
}
fn result(outcome: HandlerOutcome) -> Value {
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("{outcome:?}")
    };
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}
struct Confirm {
    declined: bool,
    summaries: Mutex<Vec<String>>,
}
#[derive(Default)]
struct Watch {
    frames: Mutex<Vec<Value>>,
    ended: tokio::sync::Notify,
}
#[async_trait]
impl watches::WatchTransport for Watch {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.frames
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        self.ended.notify_one();
        Ok(())
    }
    async fn ended(&self) {
        self.ended.notified().await;
    }
}
#[async_trait]
impl agent_ops::OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), agent_ops::OperatorConfirmError> {
        assert!(summary.chars().count() <= 200);
        self.summaries.lock().unwrap().push(summary.into());
        if self.declined {
            Err(agent_ops::OperatorConfirmError::Declined)
        } else {
            Ok(())
        }
    }
}

// Folder identity refresh only runs where volume identities exist (macOS and
// Linux); on Windows start-up has no folder read to get stuck on.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn startup_serves_health_and_reads_while_a_root_read_is_stuck() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("startup-root-read");
    let path = dir.join("project");
    let unbound = dir.join("unbound");
    std::fs::create_dir(&path).unwrap();
    std::fs::create_dir(&unbound).unwrap();
    let root = RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap();
    let unbound = RegistryStore::canonical_mutation_root(unbound.to_str().unwrap()).unwrap();
    let store = RegistryStore::open(&descriptor).unwrap();
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-startup".into()),
            name: "Startup".into(),
            roots: vec![root.clone(), unbound.clone()],
            ..Default::default()
        })
        .unwrap();
    store.bind_root(&root, "test").unwrap();
    drop(store);

    let handler = ProjectsHandler::with_runtime("origin".into(), || 3);
    let handler = Arc::new(handler);
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let (entered, pending) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let health = handler.health.clone();
    RegistryStore::before_root_read(root.clone(), move || {
        entered
            .send(health.store_ready.load(Ordering::Acquire))
            .unwrap();
        let _ = blocked.recv();
    });
    let (binding_started, binding_pending) = tokio::sync::oneshot::channel();
    let (resume, blocked) = std::sync::mpsc::channel::<()>();
    RegistryStore::before_root_read(unbound.clone(), move || {
        binding_started.send(()).unwrap();
        let _ = blocked.recv();
    });
    let mut ack = crate::tests::hello_ack(&descriptor);
    ack.machine_id = Some(serde_json::from_value(json!(NEW)).unwrap());
    let startup = tokio::spawn({
        let handler = handler.clone();
        async move { handler.on_hello_ack(&ack).await }
    });

    startup.await.unwrap();
    let ready_at_probe = tokio::select! {
        biased;
        entered = pending => entered.unwrap(),
        () = handler.root_maintenance_sql.wait() => panic!("startup did not try to read the bound root"),
    };
    assert!(
        ready_at_probe,
        "root read started before the store was ready"
    );
    let health = handler.health().await;
    assert_eq!(health.metrics.unwrap()["storeOrigin"], "this_machine");

    // The subsequent bind attempt means maintenance gave up waiting on the
    // first probe. Its OS worker is still blocked, so new reads now fail fast.
    tokio::select! {
        biased;
        entered = binding_pending => entered.unwrap(),
        () = handler.root_maintenance_sql.wait() => panic!("startup did not try to bind the unbound root"),
    }
    let enumerate = || async {
        result(
            handler
                .handle_served_request(br#"{"method":"enumerate","params":{}}"#, DIRECT)
                .await,
        )
    };
    let find_root = |reply: Value, path: &str| {
        reply["projects"][0]["rootRecords"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["root"] == path)
            .expect("registered root")
            .clone()
    };
    // Enumerate also probes the unbound folder. Waiting for it before releasing
    // the bind would make both operations expire at the bind's deadline.
    let generation = handler.health.generation.load(Ordering::Acquire);
    resume.send(()).unwrap();
    let response = handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":"resolve","params":{"canonicalRoot":root}}))
                .unwrap(),
            DIRECT,
        )
        .await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = response else {
        panic!("expected unreadable root, got {response:?}");
    };
    assert_eq!(code, "root_identity_unverifiable");
    assert_eq!(detail["reason"], "folder_unreadable");

    handler.root_maintenance_sql.wait().await;
    assert!(handler.health.generation.load(Ordering::Acquire) > generation);
    let after = enumerate().await;
    assert!(after["generation"].as_i64().unwrap() > generation);
    assert!(find_root(after.clone(), &unbound)["registrationEpoch"].is_string());
    assert_eq!(find_root(after, &root)["identity"], "unverifiable");
    release.send(()).unwrap();
    crate::tests::stop_store_tasks(&handler).await;
    drop(handler);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn store_origin_first_start_adopts_equal_is_normal_and_no_id_is_unchecked() {
    for (recorded, daemon, label) in [
        (None, Some(NEW), "this_machine"),
        (Some(NEW), Some(NEW), "this_machine"),
        (None, None, "unchecked"),
        (Some(OLD), None, "unchecked"),
    ] {
        let f = Fixture::new(recorded, daemon).await;
        let health = f.handler.health().await;
        assert_eq!(health.metrics.unwrap()["storeOrigin"], label);
        assert!(!f.handler.health.origin.is_foreign());
        assert!(f.handler.admit("assign_workspace", DIRECT).is_ok());
        assert_eq!(
            f.conn()
                .query_row("SELECT machine_id FROM store_origin", [], |r| r
                    .get::<_, String>(0))
                .optional()
                .unwrap()
                .as_deref(),
            recorded.or(daemon)
        );
        f.stop().await;
    }
}

#[tokio::test]
async fn foreign_store_refuses_every_write_class_before_decoding_or_confirmation() {
    let f = Fixture::new(Some(OLD), Some(NEW)).await;
    for method in MUTATING_METHODS.iter().copied().filter(|m| *m != ADOPT) {
        for key in [DIRECT, CORE] {
            refused(
                f.call(method, json!({}), key).await,
                "store_from_another_machine",
            );
            assert_eq!(
                f.handler.admit(method, key).unwrap_err().code,
                "store_from_another_machine",
                "{method}"
            );
        }
    }
    for tool in [
        "projects_create_workspace",
        "projects_register",
        "catalog_install",
    ] {
        refused(
            f.handler
                .handle_tool_request(json!({"name":tool,"arguments":{}}), DIRECT)
                .await,
            "store_from_another_machine",
        );
    }
    for method in cortexkit_role_agent_data::REQUIRED_OPS
        .iter()
        .copied()
        .filter(|m| {
            !matches!(
                *m,
                "agent_data.describe" | "agent_data.busy" | "agent_data.status"
            )
        })
    {
        refused(
            f.call(method, json!({}), DIRECT).await,
            "store_from_another_machine",
        );
    }
    let error = f.handler.admit_store_write().unwrap_err();
    assert_eq!(
        error.detail.unwrap(),
        json!({"storeMachineId":OLD,"daemonMachineId":NEW})
    );
    f.stop().await;
}

#[tokio::test]
async fn foreign_store_starts_no_machine_background_work_and_health_is_lock_free() {
    let f = Fixture::new(Some(OLD), Some(NEW)).await;
    assert!(
        f.handler.catch_up_task.lock().unwrap().is_none(),
        "foreign store must not start catch-up"
    );
    assert!(f.handler.move_driver_task.lock().unwrap().is_none());
    assert!(f.handler.catalog_poll_task.lock().unwrap().is_none());
    assert!(
        f.handler.session_upkeep_task.lock().unwrap().is_none(),
        "foreign store must not stamp or prune session bindings"
    );
    let held = f.handler.store.lock().unwrap();
    let health = {
        use std::{
            future::Future,
            task::{Context, Poll, Waker},
        };
        match std::pin::pin!(f.handler.health())
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(report) => report,
            Poll::Pending => panic!("health must not wait for the store mutex"),
        }
    };
    assert_eq!(health.status, HealthStatus::Degraded);
    assert_eq!(
        health.summary.as_deref(),
        Some("This database comes from another computer. You can read it here, but nothing can be changed yet.")
    );
    let metrics = health.metrics.unwrap();
    assert_eq!(metrics["storeOrigin"], "foreign");
    assert_eq!(metrics["storeMachineId"], OLD);
    assert_eq!(metrics["daemonMachineId"], NEW);
    drop(held);
    f.stop().await;
}

#[tokio::test]
async fn foreign_store_where_many_watch_and_role_never_hold_here() {
    let f = Fixture::new(Some(OLD), Some(NEW)).await;
    let where_ = result(
        f.call("agent.where", json!({"agent_id":f.id}), DIRECT)
            .await,
    );
    assert_eq!(where_["known"], false);
    assert_ne!(where_["status"], "held_here");
    let many = result(
        f.call("agent.where_many", json!({"agentIds":[f.id]}), DIRECT)
            .await,
    );
    assert_eq!(many["agents"][0]["known"], false);
    assert_ne!(many["agents"][0]["status"], "held_here");
    let role = result(f.call("role.read", json!({"role":"leader"}), DIRECT).await);
    assert_eq!(
        role,
        json!({"role":"leader","known":false,"held_here":false,"held_elsewhere":false,"epoch":0,"holder":null,
            "holder_name":null,"source":null,"stale":true})
    );
    assert_eq!(
        result(f.call("role.fence", json!({"role":"leader"}), DIRECT).await),
        json!({"role":"leader","subject":"role:leader","version":0,"epoch":0,
            "held_here":false,"holder":null,"stale":true})
    );
    f.handler.watches.resync_all();
    let watch = Watch::default();
    let body = serde_json::to_vec(&json!({"method":watches::WHERE,"params":{"agentIds":[f.id],"cursor":{"incarnation":"origin","seq":0}}})).unwrap();
    assert!(matches!(
        f.handler.serve_watch(&watch, &body, DIRECT).await,
        HandlerOutcome::Streamed
    ));
    let encoded = {
        let frames = watch.frames.lock().unwrap();
        assert!(!frames.is_empty());
        frames[0].to_string()
    };
    assert!(!encoded.contains("held_here"));
    assert!(encoded.contains("\"kind\":\"resync\""), "{encoded}");
    f.stop().await;
}

#[tokio::test]
async fn adopt_store_confirmed_clears_self_identity_and_readmits_writes() {
    let mut f = Fixture::with_projects(Some(OLD), Some(NEW), 2).await;
    let confirm = Arc::new(Confirm {
        declined: false,
        summaries: Mutex::default(),
    });
    f.handler.operator_confirmer = confirm.clone();
    result(f.call(ADOPT, json!({}), DIRECT).await);
    assert_eq!(
        f.conn()
            .query_row("SELECT count(*) FROM self_identity", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0,
        "adoption clears the old author"
    );
    assert!(f.handler.admit("assign_workspace", DIRECT).is_ok());
    assert_eq!(
        f.handler.health().await.metrics.unwrap()["storeOrigin"],
        "this_machine"
    );
    assert_eq!(
        confirm.summaries.lock().unwrap()[0],
        "Use the copied database on this computer? 2 projects stay. Folder links' approvals and permissions of the other computer are removed."
    );
    assert!(f.handler.with_store(|s| s.verify()).unwrap().ok);
    refused(f.call(ADOPT, json!({}), DIRECT).await, "store_not_foreign");
    refused(
        f.call(ADOPT, json!({"same_machine":true}), DIRECT).await,
        "store_not_foreign",
    );
    f.stop().await;
}

#[tokio::test]
async fn adopt_store_declined_and_non_direct_change_nothing_same_machine_keeps_author() {
    let mut f = Fixture::new(Some(OLD), Some(NEW)).await;
    let before = f.handler.with_store(RegistryStore::generation).unwrap();
    f.handler.operator_confirmer = Arc::new(Confirm {
        declined: true,
        summaries: Mutex::default(),
    });
    refused(f.call(ADOPT, json!({}), CORE).await, "caller_forbidden");
    refused(f.call(ADOPT, json!({}), DIRECT).await, "operator_declined");
    assert_eq!(
        f.handler.with_store(RegistryStore::generation).unwrap(),
        before
    );
    assert!(f.handler.health.origin.is_foreign());
    assert_eq!(
        f.handler
            .with_store(RegistryStore::persisted_self_author)
            .unwrap()
            .as_deref(),
        Some(OLD)
    );
    let confirm = Arc::new(Confirm {
        declined: false,
        summaries: Mutex::default(),
    });
    f.handler.operator_confirmer = confirm.clone();
    result(f.call(ADOPT, json!({"same_machine":true}), DIRECT).await);
    assert_eq!(
        confirm.summaries.lock().unwrap()[0],
        "Use this database on this computer again? Nothing is removed."
    );
    assert_eq!(
        f.handler
            .with_store(RegistryStore::persisted_self_author)
            .unwrap()
            .as_deref(),
        Some(OLD)
    );
    assert_eq!(
        f.handler.with_store(RegistryStore::generation).unwrap(),
        before
    );
    f.stop().await;
}

enum SharedAnswer {
    Entry(&'static [u8]),
    Empty,
    Unreachable,
    Stalled,
}

struct SharedProbe {
    answers: Mutex<std::collections::VecDeque<SharedAnswer>>,
    reads: std::sync::atomic::AtomicUsize,
    confirm: Arc<Confirm>,
}

#[async_trait]
impl crate::hub_switch::Probe for SharedProbe {
    fn activate(&self) {
        assert_eq!(self.confirm.summaries.lock().unwrap().len(), 1);
    }

    async fn head(&self, _: tokio::time::Instant) -> Result<u64, HandlerError> {
        Err(crate::hub_leave::not_ready())
    }

    async fn local_box(&self, _: tokio::time::Instant) -> Result<String, HandlerError> {
        panic!("a log read does not need a local signing identity");
    }

    async fn first_log_entry(
        &self,
        _: tokio::time::Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        let prior_reads = self.reads.fetch_add(1, Ordering::Relaxed);
        assert_eq!(self.confirm.summaries.lock().unwrap().len(), prior_reads);
        let answer = self.answers.lock().unwrap().pop_front().unwrap();
        match answer {
            SharedAnswer::Entry(bytes) => Ok(Some(bytes.to_vec())),
            SharedAnswer::Empty => Ok(None),
            SharedAnswer::Unreachable => Err(crate::hub_leave::not_ready()),
            SharedAnswer::Stalled => std::future::pending().await,
        }
    }
}

async fn shared_adoption_fixture(
    answers: Option<Vec<SharedAnswer>>,
) -> (Fixture, Arc<Confirm>, Option<Arc<SharedProbe>>) {
    let mut f = Fixture::with_projects(Some(OLD), Some(NEW), 2).await;
    f.seed_shared_list();
    let confirm = Arc::new(Confirm {
        declined: false,
        summaries: Mutex::default(),
    });
    let probe = answers.map(|answers| {
        Arc::new(SharedProbe {
            answers: Mutex::new(answers.into()),
            reads: Default::default(),
            confirm: confirm.clone(),
        })
    });
    f.handler.hub_switch = probe
        .clone()
        .map(|probe| crate::hub_switch::Switch::with_probe(probe));
    f.handler.operator_confirmer = confirm.clone();
    (f, confirm, probe)
}

async fn assert_shared_adoption_refused(f: &Fixture) {
    let before = f.handler.with_store(RegistryStore::generation).unwrap();
    let outcome = f.call(ADOPT, json!({}), DIRECT).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
        panic!("expected a refusal for the shared list, got {outcome:?}");
    };
    assert_eq!(code, "shared_list_not_reached");
    assert_eq!(
        detail,
        json!({"causes":[{"module":"entorhinal","code":"shared_list_not_reached","group":"wait"}]})
    );
    assert!(f.handler.health.origin.is_foreign());
    assert_eq!(
        f.handler.with_store(RegistryStore::generation).unwrap(),
        before
    );
    assert_eq!(
        f.handler
            .with_store(RegistryStore::adoption_counts)
            .unwrap(),
        (2, 1)
    );
}

#[tokio::test]
async fn adopt_shared_store_without_proof_refuses_before_prompting() {
    for answers in [
        None,
        Some(vec![SharedAnswer::Unreachable]),
        Some(vec![SharedAnswer::Empty]),
        Some(vec![SharedAnswer::Entry(b"first entry of another list")]),
        Some(vec![SharedAnswer::Stalled]),
    ] {
        let (f, confirm, probe) = shared_adoption_fixture(answers).await;
        tokio::time::pause();
        assert_shared_adoption_refused(&f).await;
        tokio::time::resume();
        assert!(confirm.summaries.lock().unwrap().is_empty());
        if let Some(probe) = probe {
            assert_eq!(probe.reads.load(Ordering::Relaxed), 1);
        }
        f.stop().await;
    }
}

#[tokio::test]
async fn adopt_shared_store_refuses_if_hub_is_lost_after_confirmation() {
    let (f, confirm, probe) = shared_adoption_fixture(Some(vec![
        SharedAnswer::Entry(FIRST_ENTRY),
        SharedAnswer::Unreachable,
    ]))
    .await;
    assert_shared_adoption_refused(&f).await;
    assert_eq!(confirm.summaries.lock().unwrap().len(), 1);
    assert_eq!(probe.unwrap().reads.load(Ordering::Relaxed), 2);
    f.stop().await;
}

#[tokio::test]
async fn adopt_shared_store_with_proof_reads_before_and_after_the_counted_question() {
    let (f, confirm, probe) = shared_adoption_fixture(Some(vec![
        SharedAnswer::Entry(FIRST_ENTRY),
        SharedAnswer::Entry(FIRST_ENTRY),
    ]))
    .await;
    assert_eq!(
        f.handler
            .with_store(RegistryStore::adoption_counts)
            .unwrap(),
        (2, 1)
    );
    assert_eq!(
        result(f.call(ADOPT, json!({}), DIRECT).await)["storeOrigin"],
        "this_machine"
    );
    assert_eq!(probe.unwrap().reads.load(Ordering::Relaxed), 2);
    assert_eq!(
        confirm.summaries.lock().unwrap().as_slice(),
        ["Use the copied database on this computer? 2 projects and 1 Fonso come back from your other computers. Folder links, approvals and permissions of the other computer are removed."]
    );
    assert_eq!(
        f.handler
            .with_store(RegistryStore::adoption_counts)
            .unwrap(),
        (0, 0)
    );
    f.stop().await;
}

#[test]
fn adopt_store_question_omits_zero_counts_and_agrees_with_singular_counts() {
    for (sharing, projects, fonsos, count_text) in [
        (true, 0, 0, ""),
        (
            true,
            1,
            0,
            "1 project comes back from your other computers. ",
        ),
        (true, 0, 1, "1 Fonso comes back from your other computers. "),
        (true, 0, 5, "5 Fonsos come back from your other computers. "),
        (false, 0, 5, ""),
        (false, 1, 5, "1 project stays. "),
    ] {
        let removal = if sharing {
            "Folder links, approvals and permissions of the other computer are removed."
        } else {
            "Folder links' approvals and permissions of the other computer are removed."
        };
        assert_eq!(
            adoption_summary(sharing, projects, fonsos),
            format!("Use the copied database on this computer? {count_text}{removal}")
        );
    }
}

struct ServedScratch {
    handler: Arc<ProjectsHandler>,
    descriptor: StorageDescriptor,
}
#[async_trait]
impl ModuleHandler for ServedScratch {
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        self.handler.handle(ctx, body).await
    }
    async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
        let ack = ModuleHelloAckBody {
            storage: Some(serde_json::to_value(&self.descriptor).unwrap()),
            machine_id: Some(serde_json::from_value(json!(NEW)).unwrap()),
            ..ack.clone()
        };
        self.handler.on_hello_ack(&ack).await;
    }
    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        self.handler.on_bind(request).await
    }
    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.handler.on_route_gone(handle).await;
    }
    async fn health(&self) -> HealthReport {
        self.handler.health().await
    }
}

#[tokio::test]
async fn adopt_store_uses_real_sdk_confirmation_on_fake_daemon() {
    use subc_client_rs::test_support::{
        BindIdentity, FrameType, ModuleHarness, OperatorAnswer, OperatorRefusal, RouteTarget,
    };
    for confirmed in [false, true] {
        let Fixture {
            mut handler,
            descriptor,
            dir,
            ..
        } = Fixture::new(Some(OLD), Some(NEW)).await;
        handler.store.lock().unwrap().take();
        let confirmer = Arc::new(agent_ops::DaemonConfirmer::new(
            handler.route_admissions.clone(),
        ));
        handler.operator_confirmer = confirmer.clone();
        let handler = Arc::new(handler);
        let observed = handler.clone();
        let answer = if confirmed {
            OperatorAnswer::Confirmed
        } else {
            OperatorAnswer::Refused {
                refusal: OperatorRefusal::Declined,
                reason: "declined".into(),
            }
        };
        let mut module = ModuleHarness::start(
            move |handle| {
                confirmer.set_module_handle(handle);
                ServedScratch {
                    handler,
                    descriptor,
                }
            },
            [answer],
        )
        .await;
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(DIRECT.0, DIRECT.1),
                    RouteTarget::ManagementSurface {
                        module_id: MODULE_ID.into(),
                    },
                    BindIdentity::new("test", "ck-projects"),
                )
                .with_principal(Principal::Direct),
            )
            .await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":ADOPT,"params":{}})).unwrap(),
            )
            .await;
        let frame = module.read_reply(route, corr).await;
        assert_eq!(
            frame.header.ty,
            if confirmed {
                FrameType::Response
            } else {
                FrameType::Error
            }
        );
        let requests: Vec<_> = module.confirm_requests().collect();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].1.summary,
            "Use the copied database on this computer? Folder links' approvals and permissions of the other computer are removed."
        );
        assert!(requests[0].1.summary.chars().count() <= 200);
        assert_eq!(
            (requests[0].1.route_channel, requests[0].1.route_epoch),
            DIRECT
        );
        assert_eq!(observed.health.origin.is_foreign(), !confirmed);
        assert_eq!(
            observed
                .with_store(RegistryStore::persisted_self_author)
                .unwrap()
                .is_some(),
            !confirmed
        );
        drop(module);
        crate::tests::stop_store_tasks(&observed).await;
        // The harness's serve task owns another reference to this handler and
        // may outlive `drop(module)`, keeping the store's slot (and so its
        // SQLite files) open. Release the slot explicitly: Windows refuses to
        // delete a folder whose files are still open.
        observed.store.lock().unwrap().take();
        drop(observed);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
