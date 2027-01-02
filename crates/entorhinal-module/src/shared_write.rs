//! Routes identity writes to the installed hub or commits them locally when
//! sharing is off. During native enable, bootstrap fences protect the snapshot.

use super::*;
use entorhinal_core::agent::{AgentPrecheck, OperatorApproval};
use entorhinal_core::folder_approval::{FolderPlan, FolderPrecheck, FolderWrite};
use entorhinal_core::project_pack::{
    Plan as PackPlan, Precheck as PackPrecheck, Request as PackRequest,
};
use entorhinal_core::workspace_approval::{
    self, WorkspaceRootPlan, WorkspaceRootPrecheck, WorkspaceRootWrite,
};
use entorhinal_core::{
    CreateWorkspaceRequest, RegisterRequest, RegistryStore, WorkspaceAssignmentPlan,
    WorkspaceAssignmentPrecheck,
};
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::path::Path;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(25);
pub(super) const OPERATOR_BOUND: Duration = Duration::from_secs(270);
pub(super) const FOLDER_ACCESS_BOUND: Duration = Duration::from_secs(120);
type PackConfirmation = ControlFlow<Vec<u8>, Box<PackPlan>>;
pub(super) type FolderAccessProbe = Arc<dyn Fn(&Path) -> Option<PathBuf> + Send + Sync>;

pub(super) fn probe_directory(path: &Path) -> Option<PathBuf> {
    let canonical = std::fs::canonicalize(path).ok();
    let _ = std::fs::read_dir(path);
    canonical
}

fn folder_access_pending() -> HandlerError {
    let message = if cfg!(target_os = "macos") {
        "Waiting for permission to access this folder. Allow access in the macOS prompt, then try again."
    } else {
        "Timed out waiting to access this folder. Check folder permissions or availability, then try again."
    };
    HandlerError::new("folder_access_pending", message)
}

pub(super) fn health_state(state: u64) -> &'static str {
    match state {
        3 => "identity_log_invariant",
        4 => "log_gap",
        5 => "log_verify_failed",
        6 => "apply_failed",
        _ => "ok",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{atomic::Ordering, Arc, Mutex};
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    const ROUTE: RouteKey = (71, 1);
    // Tokio schedules timers at millisecond precision. Advancing simulated time
    // by an extra millisecond lets a due timer fire even if its deadline was
    // rounded up; this does not measure how long SQLite takes in real time.
    const TIMER_TICK: Duration = Duration::from_millis(1);
    fn fixed_avatar() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError> {
        Ok(entorhinal_core::agent::StoredAgentAvatar {
            genome: "ab".repeat(16_384),
            avatar_type: "creature.wild".into(),
            version: Some(1),
        })
    }

    /// Require a result on the first poll, without waiting for another async task.
    /// Tests use this while a write holds the lock or waits for the log's reply,
    /// to prove that cached replies, liveness and reads do not queue behind it.
    /// This checks whether an operation waits, not how fast SQLite runs.
    fn ready<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("operation waited instead of answering from committed state"),
        }
    }

    fn pending<F: Future>(future: Pin<&mut F>) {
        assert!(
            future
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "write completed before its deadline"
        );
    }

    async fn finish<F: Future>(mut write: Pin<&mut F>) -> F::Output {
        let frozen = Instant::now();
        let result = loop {
            tokio::select! {
                result = &mut write => break result,
                () = tokio::task::yield_now() => {},
            }
        };
        assert_eq!(
            Instant::now(),
            frozen,
            "SQLite completion advanced the paused clock"
        );
        result
    }

    struct Fixture {
        dir: PathBuf,
        descriptor: StorageDescriptor,
        handler: ProjectsHandler,
    }
    impl Fixture {
        fn new(label: &str) -> Self {
            let (dir, descriptor) = crate::tests::scratch_descriptor(label);
            let handler = Self::handler(&descriptor);
            handler
                .with_store(|s| s.apply_entry("agent.cutover", "{}", "test", None, |_| Ok(())))
                .unwrap();
            Self {
                dir,
                descriptor,
                handler,
            }
        }
        fn handler(descriptor: &StorageDescriptor) -> ProjectsHandler {
            let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
            handler.agent_avatar_draw = fixed_avatar;
            *handler.store.lock().unwrap() = Some(RegistryStore::open(descriptor).unwrap());
            handler.health.store_ready.store(true, Ordering::Relaxed);
            handler.route_admissions().insert(
                ROUTE,
                RouteAdmission {
                    principal: Some(Principal::Reserved {
                        module_id: WRITER_MODULE.into(),
                    }),
                    ..RouteAdmission::default()
                },
            );
            handler
        }
        fn store(&self) -> RegistryStore {
            self.handler.with_store(|s| Ok(s.clone())).unwrap()
        }
        fn image(&self) -> Value {
            let store = self.store();
            json!({"projects":store.enumerate(None).unwrap(), "journal":store.journal_tail(0, 1000).unwrap()})
        }
        fn pending(&self) -> i64 {
            self.store()
                .identity_log_status()
                .unwrap()
                .pending_write_count
        }
        async fn call(&self, op: &str, params: Value) -> Result<Vec<u8>, HandlerError> {
            self.call_on(ROUTE, op, params).await
        }
        async fn call_on(
            &self,
            route: RouteKey,
            op: &str,
            params: Value,
        ) -> Result<Vec<u8>, HandlerError> {
            let request = serde_json::to_vec(&json!({"method":op,"params":params})).unwrap();
            match self.handler.handle_served_request(&request, route).await {
                HandlerOutcome::Response(body) => Ok(body),
                HandlerOutcome::Error { code, message } => Err(HandlerError {
                    code,
                    message,
                    detail: None,
                }),
                HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } => Err(HandlerError {
                    code,
                    message,
                    detail: Some(detail),
                }),
                _ => panic!("unexpected handler outcome"),
            }
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.handler.store.lock().unwrap().take();
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }
    fn register(id: &str, key: &str) -> Value {
        json!({"projectId":id, "name":id, "roots":[], "requestKey":key})
    }
    fn agent(key: &str) -> Value {
        json!({"role":"assistant", "name":"Ada", "tag":"helper", "request_key":key})
    }

    #[tokio::test]
    async fn create_defaults_are_atomic_explicit_avatars_win_and_entropy_failure_refuses() {
        fn failed_entropy() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError> {
            Err(HandlerError::new("storage_error", "entropy unavailable"))
        }
        fn malformed_genome() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError> {
            Ok(entorhinal_core::agent::StoredAgentAvatar {
                genome: "ab".into(),
                avatar_type: "creature.wild".into(),
                version: Some(1),
            })
        }
        {
            let mut f = Fixture::new("create-avatars");
            f.handler.agent_avatar_draw = draw_agent_avatar;
            let created: Value =
                serde_json::from_slice(&f.call("agent.create", agent("wild")).await.unwrap())
                    .unwrap();
            let id = created["result"]["agent"]["agent_id"].as_str().unwrap();
            let row = f.store().agent_row(id).unwrap().unwrap();
            assert_wild_avatar(&serde_json::to_value(&row.avatar).unwrap());
            let feed = f.store().agent_changes(0, None).unwrap();
            assert_eq!(feed.entries.len(), 1);
            assert_eq!(feed.entries[0].op, "agent.create");
            assert_eq!(feed.entries[0].row.avatar, row.avatar);
            assert_eq!(row.agent_generation, 1);
            f.handler.agent_avatar_draw = failed_entropy;
            let mut explicit = agent("explicit");
            explicit["name"] = json!("Explicit");
            explicit["avatar"] =
                json!({"type":"creature.classic","version":2,"genome":"cd".repeat(1024)});
            let reply: Value =
                serde_json::from_slice(&f.call("agent.create", explicit.clone()).await.unwrap())
                    .unwrap();
            let id = reply["result"]["agent"]["agent_id"].as_str().unwrap();
            assert_eq!(
                serde_json::to_value(f.store().agent_row(id).unwrap().unwrap().avatar).unwrap(),
                explicit["avatar"]
            );
            let before = serde_json::to_value(f.store().agent_snapshot().unwrap()).unwrap();
            let mut no_entropy = agent("no-entropy");
            no_entropy["name"] = json!("No entropy");
            assert_eq!(
                f.call("agent.create", no_entropy).await.unwrap_err().code,
                "storage_error"
            );
            assert_eq!(
                serde_json::to_value(f.store().agent_snapshot().unwrap()).unwrap(),
                before
            );
            let mut malformed = agent("malformed");
            malformed["name"] = json!("Malformed");
            malformed["avatar"] = json!({"type":"creature.wild","version":1,"genome":"ab"});
            assert_eq!(
                f.call("agent.create", malformed).await.unwrap_err().code,
                "invalid_request"
            );
            assert_eq!(
                serde_json::to_value(f.store().agent_snapshot().unwrap()).unwrap(),
                before
            );
            f.handler.agent_avatar_draw = malformed_genome;
            let mut malformed_default = agent("malformed-default");
            malformed_default["name"] = json!("Malformed default");
            assert_eq!(
                f.call("agent.create", malformed_default)
                    .await
                    .unwrap_err()
                    .code,
                "invalid_request"
            );
            assert_eq!(
                serde_json::to_value(f.store().agent_snapshot().unwrap()).unwrap(),
                before
            );
        }
    }

    #[tokio::test]
    async fn malformed_agent_cache_retry_keeps_strict_decode_and_enabling_fence() {
        let f = Fixture::new("write-agent-cache");
        f.call("agent.create", agent("cache")).await.unwrap();
        let mut malformed = agent("cache");
        malformed["residence"] = json!("removed-field");
        assert_eq!(
            f.call("agent.create", malformed).await.unwrap_err().code,
            "invalid_request"
        );
        let plan = "7b".repeat(16);
        f.store().begin_hub_enable(&plan, &"ab".repeat(16)).unwrap();
        assert_eq!(
            f.call("agent.create", agent("cache"))
                .await
                .unwrap_err()
                .code,
            "identity_log_enabling"
        );
    }

    /// A served local write that waits for SQLite's writer must hold a blocking
    /// thread. This runtime has one worker, so waiting there stops everything.
    #[tokio::test]
    async fn a_local_write_waiting_for_sqlite_leaves_health_and_reads_answering() {
        assert_eq!(tokio::runtime::Handle::current().metrics().num_workers(), 1);
        let mut f = Fixture::new("write-off-runtime");
        let root = f.dir.join("repo");
        std::fs::create_dir(&root).unwrap();
        let root = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
        assert!(std::process::Command::new("git")
            .args(["init", "--quiet", &root])
            .status()
            .unwrap()
            .success());
        let store = f.store();
        store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "P".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        let unserved = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
        let handler = std::mem::replace(&mut f.handler, unserved).into_served().0;

        let (parked, is_parked) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let held = store.clone();
        let writer = std::thread::spawn(move || {
            held.apply_entry("test.held", "{}", "test", None, |_| {
                parked.send(()).unwrap();
                // The bound only keeps a regression from hanging the suite.
                let _ = released.recv_timeout(Duration::from_secs(10));
                Ok(())
            })
            .unwrap();
        });
        is_parked.await.unwrap();

        let body = |method: &str, params: Value| {
            serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
        };
        let request = body("set_owned_remotes", json!({"root":root,"remotes":[]}));
        let mut write = Box::pin(handler.handle_served_request(&request, ROUTE));
        let read = body("enumerate", json!({}));
        let others = async {
            for _ in 0..3 {
                let health = <ProjectsHandler as ModuleHandler>::health(&handler).await;
                assert!(health.metrics.is_some());
                let reply = handler.handle_served_request(&read, ROUTE).await;
                assert!(matches!(reply, HandlerOutcome::Response(_)), "{reply:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            biased;
            outcome = &mut write => panic!("the write ran on the runtime worker: {outcome:?}"),
            () = others => {}
        }
        release.send(()).unwrap();
        let reply = write.await;
        assert!(matches!(reply, HandlerOutcome::Response(_)), "{reply:?}");
        writer.join().unwrap();
        handler.served_reads.wait().await;
        drop(store);
        handler.store.lock().unwrap().take();
    }

    /// A caller that leaves can't take back a commit that has started, so the
    /// commit keeps the writer lock and still wakes the readers.
    #[tokio::test]
    async fn a_started_local_write_finishes_and_notifies_after_its_caller_leaves() {
        static STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();
        // The avatar is drawn inside the commit job, just before its write.
        fn draw() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError> {
            STARTED.notify_one();
            fixed_avatar()
        }
        let mut f = Fixture::new("write-caller-left");
        f.handler.agent_avatar_draw = draw;
        let store = f.store();
        let before = store.generation().unwrap();
        let unserved = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
        let handler = std::mem::replace(&mut f.handler, unserved).into_served().0;
        let (parked, is_parked) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let held = store.clone();
        let writer = std::thread::spawn(move || {
            held.apply_entry("test.held", "{}", "test", None, |_| {
                parked.send(()).unwrap();
                let _ = released.recv_timeout(Duration::from_secs(10));
                Ok(())
            })
            .unwrap();
        });
        is_parked.await.unwrap();

        let request =
            serde_json::to_vec(&json!({"method":"agent.create","params":agent("left")})).unwrap();
        let committed = handler.commits.notified();
        tokio::pin!(committed);
        committed.as_mut().enable();
        {
            let mut write = Box::pin(handler.handle_served_request(&request, ROUTE));
            tokio::select! {
                biased;
                outcome = &mut write => panic!("the write didn't wait for SQLite: {outcome:?}"),
                () = STARTED.notified() => {}
            }
        }
        assert!(
            handler.writer.try_lock().is_err(),
            "another write could start before this one ended"
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), committed)
            .await
            .expect("the commit woke nobody");
        writer.join().unwrap();
        handler.served_reads.wait().await;
        // The held entry and the new Fonso's.
        assert!(store.generation().unwrap() >= before + 2);
        assert_eq!(store.agent_changes(0, None).unwrap().entries.len(), 1);
        drop(store);
        handler.store.lock().unwrap().take();
    }

    #[test]
    fn hub_move_root_keeps_the_old_project_for_this_computers_half() {
        let f = Fixture::new("write-hub-move-root");
        let store = f.store();
        let [kept, moved] = ["kept", "moved"].map(|name| {
            let path = f.dir.join(name);
            std::fs::create_dir(&path).unwrap();
            RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap()
        });
        store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "P".into(),
                roots: vec![kept, moved.clone()],
                ..Default::default()
            })
            .unwrap();
        store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                    [],
                )
            })
            .unwrap();
        let write = Write::decode(
            "move_root_to_new_project",
            json!({"fromProjectId":"pj-P","root":moved,"name":"Separated"}),
        )
        .unwrap();
        let preview = preview_local(&store, "entry", None, None, 70, || {
            write.clone().run(&store, "direct", 70, "", None, None)
        })
        .unwrap();
        let HubPreview::Shared(body, local) = write.keep_local_intent(preview).unwrap() else {
            panic!("a folder move is a shared write");
        };
        let local = serde_json::to_value(&local).unwrap();
        assert_eq!(
            local["transfer"],
            json!({"from_project":"pj-P","root":moved})
        );
        assert!(!body.to_string().contains("from_project"));
    }

    #[tokio::test(start_paused = true)]
    async fn local_writes_and_liveness_never_touch_engram_on_enabled_store() {
        let mut f = Fixture::new("write-local");
        let direct = (72, 1);
        f.handler.operator_confirmer = Arc::new(crate::agent_ops::tests::Yes);
        f.handler.route_admissions().insert(
            direct,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let resolver = crate::sessions::FakeResolver::new();
        resolver.set(
            crate::sessions::HOST_CAPABILITY,
            crate::sessions::ProviderResolution::Provider("prefrontal".into()),
        );
        f.handler.provider_resolver = resolver;
        let root = f.dir.join("repo");
        let container = f.dir.join("workers");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&container).unwrap();
        let root = crate::tests::canonical_test_path(root);
        let container = crate::tests::canonical_test_path(container);
        assert!(std::process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(&root)
            .status()
            .unwrap()
            .success());
        // Register and bind the checkout before installing a hub base.
        f.store()
            .register(
                serde_json::from_value(
                    json!({"projectId":"pj-P","name":"pj-P","roots":[root],"workspaceId":"W"}),
                )
                .unwrap(),
            )
            .unwrap();
        {
            let mut store = f.handler.store.lock().unwrap();
            let store = store.as_mut().unwrap();
            store.bind_unbound_roots("test").unwrap();
        }
        f.store()
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled', hub_log_base=0, hub_ready=1",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        f.call_on(direct, "approve_root", json!({"root":root}))
            .await
            .unwrap();
        let resolved: Value =
            serde_json::from_slice(&f.handler.resolve(json!({"canonicalRoot":root})).unwrap())
                .unwrap();
        let record = &resolved["result"]["rootRecords"][0];
        f.call("attach_derived_parent", json!({"projectId":"pj-P","root":root,"incarnation":record["incarnation"]["value"],"registrationEpoch":record["registrationEpoch"],"container":container})).await.unwrap();
        f.call_on(direct, "unapprove_root", json!({"root":root}))
            .await
            .unwrap();
        f.call("set_owned_remotes", json!({"root":root,"remotes":[]}))
            .await
            .unwrap();
        f.call_on(
            direct,
            "set_workspace_root",
            json!({"workspaceId":"W","root":container}),
        )
        .await
        .unwrap();
        f.call_on(
            direct,
            "set_workspace_root",
            json!({"workspaceId":"W","root":null}),
        )
        .await
        .unwrap();
        let lock = f.handler.writer.lock().await;
        ready(f.call(
            "agent.session_liveness",
            json!({"refs":[{"ref_kind":"pi","ref":"missing"}]}),
        ))
        .unwrap();
        drop(lock);
        f.call("remove_root", json!({"projectId":"pj-P","root":root}))
            .await
            .unwrap();
        assert_eq!(f.store().enumerate(None).unwrap().projects.len(), 1);
        assert_eq!(f.pending(), 0);
    }

    mod confirmation {
        use super::*;
        use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
        const DIRECT: RouteKey = (72, 1);
        const ID: &str = "agent_0123456789abcdef";

        type PromptAnswer = tokio::sync::oneshot::Sender<Result<(), OperatorConfirmError>>;
        struct Prompt {
            calls: Mutex<Vec<(String, RouteKey)>>,
            answers: Mutex<Vec<Option<PromptAnswer>>>,
            immediate: Option<Result<(), OperatorConfirmError>>,
        }
        impl Prompt {
            fn new(immediate: Option<Result<(), OperatorConfirmError>>) -> Arc<Self> {
                Arc::new(Self {
                    calls: Mutex::new(vec![]),
                    answers: Mutex::new(vec![]),
                    immediate,
                })
            }
            fn count(&self) -> usize {
                self.calls.lock().unwrap().len()
            }
            fn answer(&self, index: usize) {
                let _ = self.answers.lock().unwrap()[index]
                    .take()
                    .unwrap()
                    .send(Ok(()));
            }
        }
        #[async_trait]
        impl OperatorConfirmer for Prompt {
            async fn confirm_operator(
                &self,
                summary: &str,
                route: RouteKey,
            ) -> Result<(), OperatorConfirmError> {
                self.calls.lock().unwrap().push((summary.into(), route));
                if let Some(result) = self.immediate {
                    return result;
                }
                let (tx, rx) = tokio::sync::oneshot::channel();
                self.answers.lock().unwrap().push(Some(tx));
                rx.await.unwrap_or(Err(OperatorConfirmError::Declined))
            }
        }
        fn direct(f: &mut Fixture, prompt: Arc<Prompt>) {
            f.handler.operator_confirmer = prompt;
            bind(f);
        }
        fn bind(f: &Fixture) {
            f.handler.route_admissions().insert(
                DIRECT,
                RouteAdmission {
                    principal: Some(Principal::Direct),
                    ..RouteAdmission::default()
                },
            );
        }
        fn state(f: &Fixture, state: &str) {
            f.store()
                .apply_entry("fixture.state", "{}", "test", None, |tx| {
                    tx.execute("UPDATE identity_log_state SET state=?1", [state])?;
                    Ok(())
                })
                .unwrap();
        }
        fn write<'a>(
            f: &'a Fixture,
            op: &str,
            params: Value,
        ) -> impl Future<Output = Result<Vec<u8>, HandlerError>> + 'a {
            f.handler.write_wait(
                WireRequest {
                    method: op.into(),
                    params,
                },
                DIRECT,
                Instant::now(),
            )
        }

        fn blocked_folder_access(
            f: &mut Fixture,
        ) -> (
            tokio::sync::oneshot::Receiver<PathBuf>,
            std::sync::mpsc::Sender<()>,
        ) {
            let (started, observed) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let started = Mutex::new(Some(started));
            let wait = Mutex::new(wait);
            f.handler.folder_access_probe = Arc::new(move |path| {
                started
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(path.into())
                    .unwrap();
                let _ = wait.lock().unwrap().recv();
                probe_directory(path)
            });
            (observed, release)
        }

        async fn folder_probe_started(
            mut request: Pin<&mut impl Future<Output = Result<Vec<u8>, HandlerError>>>,
            started: tokio::sync::oneshot::Receiver<PathBuf>,
            path: &Path,
        ) {
            tokio::select! {
                result = &mut request => panic!("write finished before the folder access probe: {:?}", result.map(drop)),
                observed = started => assert_eq!(observed.unwrap(), path),
            }
        }

        #[tokio::test(start_paused = true)]
        async fn register_confirms_and_commits_after_slow_folder_access_probe() {
            let mut f = Fixture::new("register-folder-access");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let (started, release) = blocked_folder_access(&mut f);
            let root = f.dir.join("root");
            std::fs::create_dir(&root).unwrap();
            let root = crate::tests::canonical_test_path(root);
            let mut request = std::pin::pin!(write(
                &f,
                "register",
                json!({"projectId":"pj-folder", "name":"Folder", "roots":[root]}),
            ));
            folder_probe_started(request.as_mut(), started, &root).await;
            tokio::time::advance(Duration::from_secs(40)).await;
            pending(request.as_mut());
            assert_eq!(prompt.count(), 0);
            release.send(()).unwrap();
            let body = finish(request.as_mut()).await.unwrap();
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["result"]["projectId"], "pj-folder");
            assert_eq!(prompt.count(), 1);
            assert_eq!(f.store().enumerate(None).unwrap().projects.len(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn register_folder_access_wait_releases_store_and_stops_on_timeout_or_disconnect() {
            for disconnect in [false, true] {
                let mut f = Fixture::new("register-folder-access-stop");
                let prompt = Prompt::new(Some(Ok(())));
                direct(&mut f, prompt.clone());
                let (started, _release) = blocked_folder_access(&mut f);
                let root = f.dir.join("root");
                std::fs::create_dir(&root).unwrap();
                let root = crate::tests::canonical_test_path(root);
                let mut request = std::pin::pin!(write(
                    &f,
                    "register",
                    json!({"name":"Folder", "roots":[root]}),
                ));
                folder_probe_started(request.as_mut(), started, &root).await;
                assert!(f.handler.writer.try_lock().is_ok());
                assert!(f.handler.store.try_lock().is_ok());
                let body = f
                    .call("resolve_project_id", json!({"projectId":"pj-absent"}))
                    .await
                    .unwrap();
                let reply: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(reply["result"]["gone"], true);
                if disconnect {
                    f.handler
                        .on_route_gone(&RouteHandle::detached(DIRECT.0, DIRECT.1))
                        .await;
                    assert_eq!(
                        ready(request.as_mut()).unwrap_err().code,
                        "operator_declined"
                    );
                } else {
                    tokio::time::advance(Duration::from_secs(119)).await;
                    pending(request.as_mut());
                    tokio::time::advance(Duration::from_secs(1) + TIMER_TICK).await;
                    let error = ready(request.as_mut()).unwrap_err();
                    assert_eq!(error.code, "folder_access_pending");
                    assert_eq!(
                        error.message,
                        if cfg!(target_os = "macos") {
                            "Waiting for permission to access this folder. Allow access in the macOS prompt, then try again."
                        } else {
                            "Timed out waiting to access this folder. Check folder permissions or availability, then try again."
                        }
                    );
                }
                assert_eq!(prompt.count(), 0);
                assert!(f.store().enumerate(None).unwrap().projects.is_empty());
            }
        }

        #[tokio::test(start_paused = true)]
        async fn set_workspace_root_waits_for_folder_access_before_sql_precheck() {
            let mut f = Fixture::new("workspace-folder-access");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let (started, release) = blocked_folder_access(&mut f);
            let root = f.dir.join("root");
            std::fs::create_dir(&root).unwrap();
            let root = crate::tests::canonical_test_path(root);
            let mut request = std::pin::pin!(write(
                &f,
                "set_workspace_root",
                json!({"workspaceId":"wk-folder", "root":root}),
            ));
            folder_probe_started(request.as_mut(), started, &root).await;
            assert_eq!(prompt.count(), 0);
            // Precheck would refuse the write if it looked for the workspace now.
            f.store()
                .with_principal("test")
                .create_workspace_at(
                    CreateWorkspaceRequest {
                        workspace_id: "wk-folder".into(),
                        name: "Folder".into(),
                    },
                    700,
                )
                .unwrap();
            release.send(()).unwrap();
            finish(request.as_mut()).await.unwrap();
            assert_eq!(prompt.count(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn register_many_probes_duplicate_roots_once_before_confirmation_and_writes() {
            let mut f = Fixture::new("register-many-folder-access");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let (started, release) = blocked_folder_access(&mut f);
            let root = f.dir.join("root");
            std::fs::create_dir(&root).unwrap();
            let root = crate::tests::canonical_test_path(root);
            let mut request = std::pin::pin!(f.call_on(
                DIRECT,
                crate::register_many::METHOD,
                json!({"requestKey":"folder-access", "projects":[
                    {"name":"First", "roots":[root]}, {"name":"Second", "roots":[root]}
                ]}),
            ));
            folder_probe_started(request.as_mut(), started, &root).await;
            assert_eq!(prompt.count(), 0);
            assert!(f.store().enumerate(None).unwrap().projects.is_empty());
            release.send(()).unwrap();
            let body = finish(request.as_mut()).await.unwrap();
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["result"]["projects"][0]["status"], "registered");
            assert_eq!(reply["result"]["projects"].as_array().unwrap().len(), 2);
            assert_eq!(prompt.count(), 1);
        }

        fn image(f: &Fixture) -> Value {
            json!({"journal":f.image(), "snapshot":f.store().agent_snapshot().unwrap(), "pending":f.pending(), "generation":f.store().generation().unwrap()})
        }
        fn rows(f: &Fixture) -> Vec<entorhinal_core::JournalEntry> {
            // The project feed intentionally excludes identities. Inspect the
            // real identity journal in a transaction that always rolls back;
            // neither its observation marker nor a generation is committed.
            let mut observed = None;
            let result = f.store().apply_entry("fixture.inspect", "{}", "test", None, |tx| {
                observed = Some(tx.prepare("SELECT seq,op,payload_json,actor,request_key,created_at,principal FROM registry_journal WHERE op IN ('agent.create','agent.rename','agent.dispose','agent.update_tag','agent.set_labels','agent.set_avatar') ORDER BY seq")?
                    .query_map([], |r| Ok(entorhinal_core::JournalEntry { seq:r.get(0)?,op:r.get(1)?,payload_json:r.get(2)?,actor:r.get(3)?,request_key:r.get(4)?,created_at:r.get(5)?,principal:r.get(6)? }))?
                    .collect::<Result<Vec<_>,_>>()?);
                tx.execute_batch("SELECT fixture_observation_rollback;")
            });
            assert!(result.is_err());
            observed.unwrap()
        }
        fn stable_draw() -> Result<String, HandlerError> {
            Ok(ID.into())
        }
        fn new_request(key: &str) -> Value {
            json!({"role":"assistant","name":"Ada","tag":"helper","request_key":key,"actor":"ck-agents"})
        }
        fn id(body: &[u8]) -> String {
            serde_json::from_slice::<Value>(body).unwrap()["result"]["agent"]["agent_id"]
                .as_str()
                .unwrap()
                .into()
        }
        fn methods(id: &str) -> Vec<(&'static str, Value)> {
            vec![
                (
                    "agent.rename",
                    json!({"agent_id":id,"name":"Grace","request_key":"rename"}),
                ),
                (
                    "agent.update_tag",
                    json!({"agent_id":id,"tag":"q\"\\\né","request_key":"tag"}),
                ),
                (
                    "agent.set_labels",
                    json!({"agent_id":id,"labels":["one","é"],"request_key":"labels"}),
                ),
                (
                    "agent.set_labels",
                    json!({"agent_id":id,"labels":[],"request_key":"none"}),
                ),
                ("agent.set_avatar", avatar(id, 'a', "avatar")),
                (
                    "agent.dispose",
                    json!({"agent_id":id,"request_key":"dispose"}),
                ),
            ]
        }

        fn avatar(id: &str, fill: char, key: &str) -> Value {
            json!({"agentId":id,"type":"creature.classic","genome":fill.to_string().repeat(2048),"version":2,"request_key":key})
        }

        #[tokio::test]
        async fn confirmed_methods_pin_summaries_and_local_attribution() {
            {
                let mut f = Fixture::new("confirmed-summaries");
                let prompt = Prompt::new(Some(Ok(())));
                direct(&mut f, prompt.clone());
                f.handler.agent_id_draw = stable_draw;
                let mut params = new_request("create");
                params["tag"] = json!("q\"\\\né");
                let notified = f.handler.commits.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let target = id(&write(&f, "agent.create", params).await.unwrap());
                ready(notified.as_mut());
                for (op, params) in methods(&target) {
                    write(&f, op, params).await.unwrap();
                }
                let calls = prompt.calls.lock().unwrap().clone();
                let expected = [
                    r#"create assistant Fonso "Ada" with tag "q\"\\\u{a}é""#.into(),
                    format!("rename Fonso \"Ada\" ({target:?}) to \"Grace\""),
                    format!(r#"set tag of Fonso "Grace" ({target:?}) to "q\"\\\u{{a}}é""#),
                    format!("set labels of Fonso \"Grace\" ({target:?}) to \"one\", \"é\""),
                    format!("set labels of Fonso \"Grace\" ({target:?}) to none"),
                    "Change the avatar of \"Grace\" to creature.classic?".into(),
                    format!("retire Fonso \"Grace\" ({target:?})"),
                ];
                assert_eq!(
                    calls,
                    expected
                        .into_iter()
                        .map(|s| (s, DIRECT))
                        .collect::<Vec<_>>()
                );
                let journal = rows(&f);
                assert_eq!(journal.len(), 7);
                for row in &journal {
                    assert_eq!(row.principal.as_deref(), Some("direct"));
                    let payload: Value = serde_json::from_str(&row.payload_json).unwrap();
                    assert_eq!(payload["operator_confirmed"], true);
                    assert!(payload["entry"].get("operator_confirmed").is_none());
                    let _: entorhinal_core::agent::AgentChangeEntry =
                        serde_json::from_value(payload["entry"].clone()).unwrap();
                }
                let snapshot = f.store().agent_snapshot().unwrap();
                let changes =
                    serde_json::to_value(f.store().agent_changes(0, None).unwrap()).unwrap();
                assert!(!changes.to_string().contains("operator_confirmed"));
                f.store().rebuild().unwrap();
                assert_eq!(
                    serde_json::to_value(f.store().agent_snapshot().unwrap()).unwrap(),
                    serde_json::to_value(snapshot).unwrap()
                );
            }
        }

        async fn placed_head(f: &Fixture) -> String {
            f.handler.seed_project(
                json!({"projectId":"pj-P","name":"pj-P","workspaceId":"W1","roots":[],"requestKey":"pj-P"}),
                "reserved:prefrontal",
            )
            .unwrap();
            id(&f.call("agent.create", json!({"role":"head","name":"Head","tag":"ok","project_id":"pj-P","request_key":"head"})).await.unwrap())
        }

        #[tokio::test]
        async fn direct_workspace_writes_refuse_invalid_ids_before_prompt() {
            let mut f = Fixture::new("invalid-workspace-ids");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            f.handler
                .seed_project(
                    json!({"projectId":"pj-P","name":"pj-P"}),
                    "reserved:prefrontal",
                )
                .unwrap();
            let before = image(&f);
            for (method, params) in [
                (
                    "assign_workspace",
                    json!({"projectId":"pj-P","workspaceId":""}),
                ),
                ("register", json!({"name":"New","workspaceId":"\u{2003}"})),
                (
                    "upgrade_implicit",
                    json!({"implicitId":"old","name":"New","workspaceId":""}),
                ),
                (
                    "seed_import",
                    json!({"source":"mc","payload":{"workspaces":[{"workspaceId":"W","name":"Valid"},{"workspaceId":"","name":"Invalid"}]}}),
                ),
                (
                    "seed_import",
                    json!({"source":"mc","payload":{"members":[{"mcIdentity":"repo","workspaceId":""}]}}),
                ),
                ("set_workspace_root", json!({"workspaceId":"","root":null})),
                ("set_workspace_root", json!({"workspaceId":"","root":"/"})),
                ("approve_workspace_root", json!({"workspaceId":""})),
                ("unapprove_workspace_root", json!({"workspaceId":""})),
            ] {
                let error = write(&f, method, params).await.unwrap_err();
                assert_eq!(error.code, "invalid_workspace_id", "{method}");
                assert_eq!(prompt.count(), 0, "{method}");
                assert_eq!(image(&f), before, "{method}");
            }
        }

        #[tokio::test]
        async fn carrying_placement_prompts_exactly_and_cached_reply_is_unchanged() {
            {
                let mut f = Fixture::new("carry-confirmed");
                let prompt = Prompt::new(Some(Ok(())));
                direct(&mut f, prompt.clone());
                write(&f, "register", json!({"projectId":"pj-empty","name":"Empty","roots":[],"workspaceId":"W1","requestKey":"pj-empty"})).await.unwrap();
                assert_eq!(prompt.count(), 1);
                prompt.calls.lock().unwrap().clear();
                placed_head(&f).await;
                let params = json!({"projectId":"pj-P","workspaceId":"W2","requestKey":"carry"});
                let committed = write(&f, "assign_workspace", params.clone()).await.unwrap();
                assert_eq!(
                    *prompt.calls.lock().unwrap(),
                    vec![("move \"pj-P\" to \"W2\": \"Head\"".into(), DIRECT)]
                );
                assert!(
                    serde_json::from_slice::<Value>(&committed).unwrap()["result"]
                        .get("incarnation")
                        .is_none()
                );
                assert_eq!(
                    committed,
                    f.store()
                        .shared_request_cache("assign_workspace", Some("carry"))
                        .unwrap()
                        .unwrap()
                );
                prompt.calls.lock().unwrap().clear();
                let before = image(&f);
                assert_eq!(
                    write(&f, "assign_workspace", params).await.unwrap(),
                    committed
                );
                assert_eq!(prompt.count(), 0);
                assert_eq!(image(&f), before);
                assert!(f.store().verify().unwrap().ok);
                assert!(f.store().rebuild().unwrap().replay.ok);
            }
        }

        #[tokio::test]
        async fn carrying_refusals_precede_prompt_and_sync_direct_requires_approval() {
            let mut f = Fixture::new("carry-refusals");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let moving = placed_head(&f).await;
            f.handler.seed_project(
                json!({"projectId":"pj-Q","name":"pj-Q","workspaceId":"W2","roots":[],"requestKey":"pj-Q"}),
                "reserved:prefrontal",
            )
            .unwrap();
            let holder = id(&f.call("agent.create", json!({"role":"head","name":"Head","tag":"ok","project_id":"pj-Q","request_key":"holder"})).await.unwrap());
            let before = image(&f);
            let error = write(
                &f,
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W2","requestKey":"taken"}),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, "name_conflict");
            assert_eq!(
                error.detail.unwrap(),
                json!({
                    "agent_id":moving,"holder_agent_id":holder,"workspace_id":"W2",
                    "causes":[{"module":"entorhinal","code":"name_taken_in_workspace","group":"settings",
                               "values":{"name":"Head","workspace":"W2","project":"pj-Q"}}],
                })
            );
            assert_eq!(prompt.count(), 0);
            assert_eq!(image(&f), before);
            assert_eq!(
                write(
                    &f,
                    "assign_workspace",
                    json!({"projectId":"missing","workspaceId":"W3"})
                )
                .await
                .unwrap_err()
                .code,
                "not_found"
            );
            let params = json!({"projectId":"pj-P","workspaceId":"W3","requestKey":"sync"});
            let body =
                serde_json::to_vec(&json!({"method":"assign_workspace","params":params})).unwrap();
            assert!(
                matches!(f.handler.handle_request(&body, DIRECT), HandlerOutcome::Error {code, ..} if code == "operator_approval_stale")
            );
            assert_eq!(image(&f), before);
            assert!(matches!(
                f.handler.handle_request(&body, ROUTE),
                HandlerOutcome::Response(_)
            ));
            f.call(
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W1","requestKey":"executive"}),
            )
            .await
            .unwrap();
            assert_eq!(prompt.count(), 0);
            assert!(f.store().verify().unwrap().ok);
            assert!(f.store().rebuild().unwrap().replay.ok);
        }

        #[tokio::test]
        async fn unplace_project_prompts_once_then_replays_and_keeps_retired_claims() {
            let mut f = Fixture::new("unplace-project");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let head = placed_head(&f).await;
            let params = json!({"projectId":"pj-P","workspaceId":null,"requestKey":"unplace"});
            let before = image(&f);
            let err = write(&f, "assign_workspace", params.clone())
                .await
                .unwrap_err();
            assert_eq!(err.code, "workspace_required");
            assert_eq!(
                err.detail,
                Some(json!({"project_id":"pj-P","agent_ids":[head]}))
            );
            assert_eq!(image(&f), before);
            assert_eq!(prompt.count(), 0);
            assert_eq!(
                write(&f, "assign_workspace", json!({"projectId":"pj-P"}))
                    .await
                    .unwrap_err()
                    .code,
                "invalid_params"
            );

            f.call(
                "agent.dispose",
                json!({"agent_id":head,"request_key":"retire"}),
            )
            .await
            .unwrap();
            let claims = f.store().agent_claims(&head).unwrap();
            assert!(claims.iter().all(|claim| claim.released_at_ms.is_some()));
            f.call("agent.create", json!({"role":"workspace_head","name":"Workspace Lead","tag":"ok","workspace_id":"W1","request_key":"workspace-head"}))
                .await
                .unwrap();
            let committed = write(&f, "assign_workspace", params.clone()).await.unwrap();
            assert_eq!(
                *prompt.calls.lock().unwrap(),
                vec![("take \"pj-P\" out of \"W1\"".into(), DIRECT)]
            );
            let reply: Value = serde_json::from_slice(&committed).unwrap();
            assert_eq!(reply["result"]["projectId"], "pj-P");
            assert_eq!(reply["result"].get("workspaceId"), Some(&Value::Null));
            assert_eq!(reply["result"]["noop"], false);
            assert_eq!(f.store().agent_claims(&head).unwrap(), claims);
            assert_eq!(
                write(&f, "assign_workspace", params).await.unwrap(),
                committed
            );
            let generation = f.store().generation().unwrap();
            let noop = write(
                &f,
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":null}),
            )
            .await
            .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&noop).unwrap()["result"]["noop"],
                true
            );
            assert_eq!(prompt.count(), 1);
            assert_eq!(f.store().generation().unwrap(), generation);
            assert_eq!(
                f.store().journal_tail(generation - 1, 1).unwrap().entries[0].op,
                "project.unplace"
            );
            assert_eq!(
                f.store().enumerate(None).unwrap().projects[0].workspace_id,
                None
            );
            let after = image(&f);
            assert!(f.store().verify().unwrap().ok);
            assert!(f.store().rebuild().unwrap().replay.ok);
            assert_eq!(image(&f), after);
        }

        #[tokio::test]
        async fn unplace_project_rechecks_approval_if_placement_moves() {
            let mut f = Fixture::new("unplace-stale");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            f.handler
                .seed_project(
                    json!({"projectId":"pj-P","name":"P","workspaceId":"W1"}),
                    "reserved:prefrontal",
                )
                .unwrap();
            let mut waiting = Box::pin(write(
                &f,
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":null,"requestKey":"stale"}),
            ));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);
            f.call(
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W2"}),
            )
            .await
            .unwrap();
            let before = image(&f);
            prompt.answer(0);
            assert_eq!(waiting.await.unwrap_err().code, "operator_approval_stale");
            assert_eq!(image(&f), before);
        }

        #[tokio::test]
        async fn project_domain_refuses_a_change_made_while_the_prompt_is_open() {
            let mut f = Fixture::new("domain-stale");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            f.handler
                .seed_project(
                    json!({"projectId":"pj-P","name":"P"}),
                    "reserved:prefrontal",
                )
                .unwrap();
            let domain = |value: &str, key: &str| json!({"project_id":"pj-P","domain":value,"request_key":key});
            let request = domain("@example/software", "prompted");
            let mut waiting = Box::pin(write(&f, "project.set_domain", request.clone()));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);
            f.call("project.set_domain", domain("@example/personal", "other"))
                .await
                .unwrap();
            let before = image(&f);
            prompt.answer(0);
            assert_eq!(waiting.await.unwrap_err().code, "operator_approval_stale");
            assert_eq!(image(&f), before);

            let mut waiting = Box::pin(write(&f, "project.set_domain", request));
            pending(waiting.as_mut());
            prompt.answer(1);
            let reply: Value = serde_json::from_slice(&waiting.await.unwrap()).unwrap();
            assert_eq!(reply["result"]["domain"], "@example/software");
        }

        #[tokio::test]
        async fn carrying_approval_rechecks_summary_under_writer_lock() {
            let mut f = Fixture::new("carry-stale");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            let moving = placed_head(&f).await;
            let mut waiting = Box::pin(write(
                &f,
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W2","requestKey":"stale"}),
            ));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);
            f.call(
                "agent.rename",
                json!({"agent_id":moving,"name":"Changed","request_key":"rename"}),
            )
            .await
            .unwrap();
            let before = image(&f);
            prompt.answer(0);
            assert_eq!(waiting.await.unwrap_err().code, "operator_approval_stale");
            assert_eq!(image(&f), before);
        }

        #[tokio::test(start_paused = true)]
        async fn registry_review_workspace_carry_rechecks_source_workspace() {
            let mut f = Fixture::new("carry-source-changed");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            placed_head(&f).await;
            let mut waiting = Box::pin(write(
                &f,
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W3","requestKey":"to-w3"}),
            ));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);
            f.call(
                "assign_workspace",
                json!({"projectId":"pj-P","workspaceId":"W2","requestKey":"to-w2"}),
            )
            .await
            .unwrap();
            let before = image(&f);
            prompt.answer(0);
            assert_eq!(waiting.await.unwrap_err().code, "operator_approval_stale");
            assert_eq!(image(&f), before);
        }

        #[tokio::test(start_paused = true)]
        async fn registry_review_folder_prompt_does_not_keep_store_lease() {
            let mut f = Fixture::new("folder-prompt-lease");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            let mut waiting = Box::pin(write(
                &f,
                "register",
                json!({"projectId":"pj-P","name":"Project","roots":[]}),
            ));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);
            drop(f.handler.store.lock().unwrap().take());

            let while_prompting = RegistryStore::open(&f.descriptor);
            drop(waiting);
            assert!(
                !matches!(&while_prompting, Err(error) if error.is_lease_held()),
                "the outstanding operator request kept the old store lease"
            );
            while_prompting.unwrap();
        }

        #[tokio::test]
        async fn refusals_are_unpersisted_and_retries_prompt_again() {
            for error in [
                OperatorConfirmError::Declined,
                OperatorConfirmError::PresenceUnavailable,
                OperatorConfirmError::Unsupported,
            ] {
                let mut f = Fixture::new("confirmation-refused");
                let prompt = Prompt::new(Some(Err(error)));
                direct(&mut f, prompt.clone());
                let before = image(&f);
                for _ in 0..2 {
                    let result = write(&f, "agent.create", new_request("refused"))
                        .await
                        .unwrap_err();
                    assert_eq!(
                        result.code,
                        if matches!(error, OperatorConfirmError::Declined) {
                            "operator_declined"
                        } else {
                            "operator_presence_unavailable"
                        }
                    );
                    assert_eq!(image(&f), before);
                }
                assert_eq!(prompt.count(), 2);
            }
        }

        #[tokio::test]
        async fn prechecks_replay_and_domain_refusals_do_not_wait_for_writer_or_prompt() {
            {
                let mut f = Fixture::new("confirmation-precheck");
                let prompt = Prompt::new(Some(Ok(())));
                direct(&mut f, prompt.clone());
                let landed = write(&f, "agent.create", new_request("landed"))
                    .await
                    .unwrap();
                let target = id(&landed);
                f.handler.seed_project(json!({"projectId":"pj-P","name":"pj-P","workspaceId":"W1","roots":[],"requestKey":"pj-P"}), "reserved:prefrontal").unwrap();
                f.handler
                    .seed_project(
                        register("pj-unplaced", "pj-unplaced"),
                        "reserved:prefrontal",
                    )
                    .unwrap();
                f.call("agent.create", json!({"role":"head","name":"Head","tag":"ok","project_id":"pj-P","request_key":"head"})).await.unwrap();
                let lock = f.handler.writer.lock().await;
                let before = image(&f);
                let body = ready(write(&f, "agent.create", json!({"role":"assistant","name":"different","tag":"changed","request_key":"landed"}))).unwrap();
                assert_eq!(id(&body), target);
                assert_eq!(body, landed);
                for (op, params, code) in [
                    (
                        "agent.rename",
                        json!({"agent_id":target,"name":"Other","request_key":"landed"}),
                        "request_key_reused_across_ops",
                    ),
                    (
                        "agent.create",
                        json!({"role":"assistant","name":"X","tag":"ok"}),
                        "request_key_required",
                    ),
                    (
                        "agent.create",
                        json!({"role":"assistant","name":"","tag":"ok","request_key":"bad"}),
                        "invalid_name",
                    ),
                    (
                        "agent.create",
                        json!({"role":"head","name":"Another","tag":"ok","project_id":"pj-P","request_key":"taken"}),
                        "agent_project_taken",
                    ),
                    (
                        "agent.create",
                        json!({"role":"head","name":"Head","tag":"ok","project_id":"pj-unplaced","request_key":"workspace"}),
                        "unresolved_workspace",
                    ),
                    (
                        "agent.rename",
                        json!({"agent_id":"agent_00000000","name":"X","request_key":"unknown"}),
                        "unknown_agent",
                    ),
                    (
                        "agent.create",
                        json!({"role":"head","name":"H","tag":"ok","request_key":"shape"}),
                        "invalid_role_shape",
                    ),
                    (
                        "agent.create",
                        json!({"role":"hiree","name":"Hire","tag":"ok","project_id":"pj-P","supervisor_agent_id":target,"request_key":"supervisor"}),
                        "invalid_supervisor",
                    ),
                    (
                        "agent.create",
                        json!({"role":"assistant","name":"X","tag":"ok","request_key":"fields","bad":true}),
                        "invalid_request",
                    ),
                ] {
                    assert_eq!(ready(write(&f, op, params)).unwrap_err().code, code);
                }
                assert_eq!(image(&f), before);
                assert_eq!(prompt.count(), 1);
                drop(lock);
                for state_name in ["enabling", "joining"] {
                    state(&f, state_name);
                    for key in ["landed", "fresh"] {
                        assert_eq!(
                            ready(write(&f, "agent.create", new_request(key)))
                                .unwrap_err()
                                .code,
                            "identity_log_enabling"
                        );
                    }
                }
                state(&f, "disabled");
                f.store()
                    .apply_entry("fixture.uncut", "{}", "test", None, |tx| {
                        tx.execute("DELETE FROM registry_journal WHERE op='agent.cutover'", [])?;
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(
                    ready(write(&f, "agent.create", new_request("uncut")))
                        .unwrap_err()
                        .code,
                    "authority_not_cut_over"
                );
                assert_eq!(
                    id(&ready(write(&f, "agent.create", new_request("landed"))).unwrap()),
                    target
                );
                f.handler
                    .route_admissions()
                    .get_mut(&DIRECT)
                    .unwrap()
                    .flow_id = Some("flow".into());
                assert_eq!(
                    ready(write(&f, "agent.create", new_request("flow")))
                        .unwrap_err()
                        .code,
                    "flow_scope_not_admitted"
                );
                assert_eq!(prompt.count(), 1);
            }
            let f = Fixture::new("confirmation-default-unsupported");
            bind(&f);
            state(&f, "disabled");
            let before = image(&f);
            let error = write(&f, "agent.create", new_request("unsupported"))
                .await
                .unwrap_err();
            assert_eq!(error.code, "operator_presence_unavailable");
            assert_eq!(
                error.message,
                "This computer's daemon can't ask you to verify it's you."
            );
            assert_eq!(image(&f), before);
        }

        #[tokio::test]
        async fn escaped_summary_cap_is_scalar_based_and_placement_is_pinned() {
            let mut f = Fixture::new("confirmation-summary-cap");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            // Literal escaped prefix, followed by a multibyte tag and an
            // interior newline (trailing whitespace would be trimmed).
            let prefix = "create assistant Fonso \"Ada\" with tag \"";
            let suffix = r#"\u{a}x""#;
            let n = 200 - prefix.chars().count() - suffix.chars().count();
            let padding = "é".repeat(50) + &"x".repeat(n - 50);
            let tag = format!("{padding}\nx");
            let mut params = new_request("cap");
            params["tag"] = json!(tag);
            write(&f, "agent.create", params.clone()).await.unwrap();
            assert_eq!(prompt.calls.lock().unwrap()[0].0.chars().count(), 200);
            assert_eq!(
                prompt.calls.lock().unwrap()[0].0,
                format!("{prefix}{padding}{suffix}")
            );
            params["request_key"] = json!("over");
            params["name"] = json!("Bob");
            params["tag"] = json!(format!("{tag}x"));
            assert_eq!(
                ready(write(&f, "agent.create", params)).unwrap_err().code,
                "operator_summary_too_long"
            );
            assert_eq!(prompt.count(), 1);
            f.handler.seed_project(json!({"projectId":"pj-P","name":"pj-P","workspaceId":"W","roots":[],"requestKey":"project"}), "reserved:prefrontal").unwrap();
            f.call(
                "agent.create",
                json!({"role":"head","name":"H","tag":"ok","project_id":"pj-P","request_key":"H"}),
            )
            .await
            .unwrap();
            let head = f
                .store()
                .agent_snapshot()
                .unwrap()
                .agents
                .iter()
                .find(|a| a.role == "head")
                .unwrap()
                .agent_id
                .clone();
            write(&f, "agent.create", json!({"role":"hiree","name":"Hire","tag":"ok","project_id":"pj-P","supervisor_agent_id":head,"request_key":"hire"})).await.unwrap();
            assert_eq!(prompt.calls.lock().unwrap()[1].0, format!("create hiree Fonso \"Hire\" for project \"pj-P\" in workspace \"W\" supervised by \"H\" ({head:?}) with tag \"ok\""));
            write(&f, "agent.create", json!({"role":"workspace_head","name":"WH","tag":"ok","workspace_id":"W","request_key":"WH"})).await.unwrap();
            assert_eq!(
                prompt.calls.lock().unwrap()[2].0,
                "create workspace head Fonso \"WH\" for workspace \"W\" with tag \"ok\""
            );
        }

        #[tokio::test]
        async fn relay_bytes_are_unchanged_and_unconfirmed_seams_stay_closed() {
            let mut f = Fixture::new("confirmation-relay");
            let mut baseline = Fixture::new("confirmation-relay-baseline");
            let prompt = Prompt::new(Some(Err(OperatorConfirmError::Declined)));
            direct(&mut f, prompt.clone());
            f.handler.agent_id_draw = stable_draw;
            baseline.handler.agent_id_draw = stable_draw;
            for (op, params) in
                std::iter::once(("agent.create", new_request("create"))).chain(methods(ID))
            {
                assert_eq!(
                    f.call(op, params.clone()).await.unwrap(),
                    baseline.call(op, params).await.unwrap()
                );
            }
            let actual = rows(&f);
            let expected = rows(&baseline);
            assert_eq!(
                serde_json::to_vec(&actual).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
            assert!(actual
                .iter()
                .all(|r| r.principal.as_deref() == Some("reserved:prefrontal")
                    && !r.payload_json.contains("operator_confirmed")));
            let before = image(&f);
            for op in ["agent.set_github_identity", "agent.merge", "agent.import"] {
                assert_eq!(
                    ready(write(&f, op, Value::Null)).unwrap_err().code,
                    "direct_identity_write_not_admitted"
                );
            }
            for cut in [true, false] {
                if !cut {
                    f.store()
                        .apply_entry("fixture.uncut", "{}", "test", None, |tx| {
                            tx.execute(
                                "DELETE FROM registry_journal WHERE op='agent.cutover'",
                                [],
                            )?;
                            Ok(())
                        })
                        .unwrap();
                }
                let snapshot = image(&f);
                for op in agent_ops::CONFIRMABLE_METHODS
                    .iter()
                    .filter(|op| op.starts_with("agent."))
                {
                    let body = serde_json::to_vec(&json!({"method":op,"params":null})).unwrap();
                    let outcome = f.handler.handle_request(&body, DIRECT);
                    assert!(
                        matches!(outcome, HandlerOutcome::Error {code, ..} | HandlerOutcome::ErrorWithDetail {code, ..} if code == "direct_identity_write_not_admitted")
                    );
                }
                assert_eq!(image(&f), snapshot);
            }
            assert_eq!(prompt.count(), 0);
            assert_eq!(
                before["snapshot"]["agents"],
                image(&f)["snapshot"]["agents"]
            );
            assert_eq!(
                before["snapshot"]["claims"],
                image(&f)["snapshot"]["claims"]
            );
        }

        #[tokio::test]
        async fn direct_avatar_refuses_stale_approval_and_executive_does_not_prompt() {
            let mut f = Fixture::new("avatar-stale-approval");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            let target = id(&f.call("agent.create", new_request("create")).await.unwrap());
            let params = avatar(&target, 'a', "direct-avatar");
            let mut waiting = Box::pin(f.call_on(DIRECT, "agent.set_avatar", params));
            pending(waiting.as_mut());
            assert_eq!(prompt.count(), 1);

            // The executive can change the avatar while the prompt is unanswered.
            let exec = avatar(&target, 'b', "executive-avatar");
            ready(f.call("agent.set_avatar", exec.clone())).unwrap();
            assert_eq!(
                f.store()
                    .agent_row(&target)
                    .unwrap()
                    .unwrap()
                    .avatar
                    .unwrap()
                    .genome,
                exec["genome"].as_str().unwrap()
            );
            let after_executive = image(&f);
            prompt.answer(0);
            assert_eq!(waiting.await.unwrap_err().code, "operator_approval_stale");
            assert_eq!(image(&f), after_executive);
            assert_eq!(prompt.count(), 1);
        }

        #[tokio::test]
        async fn direct_avatar_summary_uses_id_when_the_escaped_name_does_not_fit() {
            let mut f = Fixture::new("avatar-summary-fallback");
            let prompt = Prompt::new(Some(Ok(())));
            direct(&mut f, prompt.clone());
            let mut create = new_request("create");
            create["name"] = json!("\u{e000}".repeat(24));
            let target = id(&f.call("agent.create", create).await.unwrap());
            f.call_on(DIRECT, "agent.set_avatar", avatar(&target, 'a', "avatar"))
                .await
                .unwrap();
            assert_eq!(
                prompt.calls.lock().unwrap().as_slice(),
                [(
                    format!("Change the avatar of {target:?} to creature.classic?"),
                    DIRECT
                )]
            );
        }

        #[tokio::test]
        async fn prompt_holds_no_locks_and_revalidation_catches_name_and_placement_changes() {
            for change in ["name", "placement"] {
                let mut f = Fixture::new("confirmation-unlocked");
                let prompt = Prompt::new(None);
                direct(&mut f, prompt.clone());
                let params = if change == "placement" {
                    f.handler.seed_project(json!({"projectId":"pj-P","name":"pj-P","workspaceId":"W1","roots":[],"requestKey":"pj-P"}), "reserved:prefrontal").unwrap();
                    json!({"role":"head","name":"Ada","tag":"ok","project_id":"pj-P","request_key":"direct"})
                } else {
                    new_request("direct")
                };
                let mut waiting = Box::pin(write(&f, "agent.create", params));
                pending(waiting.as_mut());
                assert_eq!(prompt.count(), 1);
                // Assert completion order while the prompt is still unanswered.
                f.handler
                    .seed_project(register("pj-other", "other"), "reserved:prefrontal")
                    .unwrap();
                if change == "name" {
                    f.call("agent.create", new_request("core")).await.unwrap();
                } else {
                    f.call(
                        "assign_workspace",
                        json!({"projectId":"pj-P","workspaceId":"W2","requestKey":"move"}),
                    )
                    .await
                    .unwrap();
                }
                let before = image(&f);
                prompt.answer(0);
                assert_eq!(
                    waiting.await.unwrap_err().code,
                    if change == "name" {
                        "name_conflict"
                    } else {
                        "operator_approval_stale"
                    }
                );
                assert_eq!(image(&f), before);
                assert_eq!(prompt.count(), 1);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn busy_slot_survives_approval_and_releases_on_finish_drop_and_deadline() {
            let mut f = Fixture::new("confirmation-busy");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            let mut first = Box::pin(write(&f, "agent.create", new_request("first")));
            pending(first.as_mut());
            assert_eq!(
                ready(write(&f, "agent.create", new_request("second")))
                    .unwrap_err()
                    .code,
                "operator_confirmation_busy"
            );
            let lock = f.handler.writer.lock().await;
            prompt.answer(0);
            pending(first.as_mut());
            assert_eq!(
                ready(write(&f, "agent.create", new_request("second")))
                    .unwrap_err()
                    .code,
                "operator_confirmation_busy"
            );
            drop(lock);
            first.await.unwrap();
            let mut next = new_request("next");
            next["name"] = json!("Bob");
            let mut abandoned = Box::pin(write(&f, "agent.create", next.clone()));
            pending(abandoned.as_mut());
            drop(abandoned);
            prompt.answer(1);
            assert_eq!(rows(&f).len(), 1);
            let received = Instant::now();
            let mut expired = Box::pin(f.handler.write_wait(
                WireRequest {
                    method: "agent.create".into(),
                    params: next.clone(),
                },
                DIRECT,
                received,
            ));
            pending(expired.as_mut());
            tokio::time::advance(Duration::from_secs(270) + TIMER_TICK).await;
            assert_eq!(
                ready(expired.as_mut()).unwrap_err().code,
                "operator_declined"
            );
            drop(expired);
            let mut last = Box::pin(write(&f, "agent.create", next));
            pending(last.as_mut());
            prompt.answer(3);
            last.await.unwrap();
            assert_eq!(prompt.count(), 4);
            assert_eq!(rows(&f).len(), 2);
        }

        #[tokio::test]
        async fn route_closure_wins_ready_prompt_and_lock_and_admission_slot_gap() {
            for stage in ["prompt", "lock", "admission"] {
                let mut f = Fixture::new("confirmation-route-close");
                let prompt = Prompt::new(None);
                direct(&mut f, prompt.clone());
                let barrier = Arc::new(tokio::sync::Barrier::new(2));
                if stage == "admission" {
                    f.handler.confirmation_admission_barrier = Some(barrier.clone());
                }
                let lock = f.handler.writer.clone().lock_owned().await;
                let before = image(&f);
                let mut first = Box::pin(write(&f, "agent.create", new_request("closed")));
                pending(first.as_mut());
                if stage == "lock" {
                    prompt.answer(0);
                    pending(first.as_mut());
                }
                f.handler
                    .on_route_gone(&RouteHandle::detached(DIRECT.0, DIRECT.1))
                    .await;
                if stage == "prompt" {
                    prompt.answer(0);
                }
                if stage == "admission" {
                    barrier.wait().await;
                }
                drop(lock);
                assert_eq!(first.await.unwrap_err().code, "operator_declined");
                assert_eq!(prompt.count(), if stage == "admission" { 0 } else { 1 });
                assert_eq!(image(&f), before);

                f.handler.confirmation_admission_barrier = None;
                bind(&f);
                let count = prompt.count();
                let mut later = Box::pin(write(&f, "agent.create", new_request("live")));
                pending(later.as_mut());
                prompt.answer(count);
                later.await.unwrap();
                assert_eq!(rows(&f).len(), 1);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn approval_starts_stage_deadlines_and_late_approval_is_clamped() {
            for late in [false, true] {
                let mut f = Fixture::new("confirmation-stage-deadline");
                let prompt = Prompt::new(None);
                direct(&mut f, prompt.clone());
                let received = Instant::now();
                let mut first = std::pin::pin!(write(&f, "agent.create", new_request("deadline")));
                pending(first.as_mut());
                tokio::time::advance(Duration::from_secs(if late { 260 } else { 30 })).await;
                let approval = Instant::now();
                let lock = f.handler.writer.clone().lock_owned().await;
                let before = image(&f);
                prompt.answer(0);
                pending(first.as_mut());
                let bound =
                    (approval + Duration::from_secs(25)).min(received + Duration::from_secs(270));
                tokio::time::advance(
                    bound.saturating_duration_since(Instant::now()) - Duration::from_secs(1),
                )
                .await;
                pending(first.as_mut());
                tokio::time::advance(Duration::from_secs(1) + TIMER_TICK).await;
                assert_eq!(
                    ready(first.as_mut()).unwrap_err().code,
                    "identity_log_contended"
                );
                drop(lock);
                assert_eq!(prompt.count(), 1);
                assert_eq!(image(&f), before);
            }
            // A late approval still gets a fresh write budget.
            let mut f = Fixture::new("confirmation-delayed-success");
            let prompt = Prompt::new(None);
            direct(&mut f, prompt.clone());
            let mut first = std::pin::pin!(write(&f, "agent.create", new_request("delayed")));
            pending(first.as_mut());
            tokio::time::advance(Duration::from_secs(30)).await;
            prompt.answer(0);
            finish(first.as_mut()).await.unwrap();
            assert_eq!(rows(&f).len(), 1);
        }
        /// The tests above answer the prompt through a stub confirmer. These
        /// serve the real handler, with the confirmer production builds, over
        /// the SDK's in-process stand-in daemon: the `operator.confirm` request,
        /// the scripted answer and any withdrawal cross the SDK's real
        /// connection and its real error mapping.
        mod served {
            use super::*;
            use crate::agent_ops::DaemonConfirmer;
            use subc_client_rs::test_support::{
                BindIdentity, Frame, FrameType, ModuleHarness, OperatorAnswer, OperatorRefusal,
                RouteTarget,
            };
            use subc_protocol::session::OperatorConfirmKind;

            /// The stand-in's HELLO_ACK carries no storage descriptor, and the
            /// real `on_hello_ack` refuses to open a store without one.
            /// This wrapper gives it the fixture's scratch descriptor and
            /// forwards every hook `ProjectsHandler` implements, unchanged.
            struct Scratch {
                handler: Arc<ProjectsHandler>,
                descriptor: StorageDescriptor,
            }
            #[async_trait]
            impl ModuleHandler for Scratch {
                async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
                    self.handler.handle(ctx, body).await
                }
                async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
                    let ack = ModuleHelloAckBody {
                        storage: Some(serde_json::to_value(&self.descriptor).unwrap()),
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

            /// Serve a fresh handler over the fixture's store, which already
            /// holds the `agent.cutover` marker, and bind one `Direct` route.
            /// Also returns a clone of the served handler: its background
            /// tasks keep the store files open, so a test must stop them
            /// (`finish`) before the fixture deletes its folder, or Windows
            /// refuses the deletion.
            async fn start(
                f: &mut Fixture,
                answers: impl IntoIterator<Item = OperatorAnswer>,
            ) -> (ModuleHarness, RouteHandle, Arc<ProjectsHandler>) {
                // Disabled keeps the write local, so no log stand-in is needed.
                state(f, "disabled");
                // Release the fixture's store and its lease. The served
                // handler's own `on_hello_ack` reopens the same file into the
                // same shared slot, so the fixture's helpers read its writes.
                f.handler.store.lock().unwrap().take();
                let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
                handler.store = f.handler.store.clone();
                // Built as `serve_module` builds it: the confirmer shares the
                // handler's route admissions and receives the live module
                // handle before any request is served.
                let confirmer = Arc::new(DaemonConfirmer::new(handler.route_admissions.clone()));
                let handler = Arc::new(handler.with_operator_confirmer(confirmer.clone()));
                let served = handler.clone();
                let descriptor = f.descriptor.clone();
                let mut module = ModuleHarness::start(
                    move |handle| {
                        confirmer.set_module_handle(handle);
                        Scratch {
                            handler,
                            descriptor,
                        }
                    },
                    answers,
                )
                .await;
                assert!(
                    f.handler.store.lock().unwrap().is_some(),
                    "the served handler must open the scratch store"
                );
                let route = module
                    .bind_route(
                        RouteBindRequest::new(
                            RouteHandle::detached(DIRECT.0, DIRECT.1),
                            RouteTarget::ToolProvider {
                                module_id: MODULE_ID.into(),
                            },
                            BindIdentity::new("test", "ck-agents"),
                        )
                        .with_principal(Principal::Direct),
                    )
                    .await;
                (module, route, served)
            }

            /// Shut the harness down and stop the served handler's background
            /// tasks, so no task still holds the store when the fixture drops.
            async fn finish(module: &mut ModuleHarness, served: &ProjectsHandler) {
                module.shutdown().await;
                crate::tests::stop_store_tasks(served).await;
            }

            async fn call(
                module: &mut ModuleHarness,
                route: RouteHandle,
                method: &str,
                params: Value,
            ) -> Frame {
                let body = json!({"method":method,"params":params});
                let corr = module
                    .send_request(route, serde_json::to_vec(&body).unwrap())
                    .await;
                tokio::time::timeout(Duration::from_secs(30), module.read_reply(route, corr))
                    .await
                    .expect("the served handler never replied")
            }

            async fn create(module: &mut ModuleHarness, route: RouteHandle) -> Frame {
                call(module, route, "agent.create", new_request("served")).await
            }

            /// The one confirm request the module sent, checked against the
            /// exact summary and the caller's route; returns its correlation.
            fn one_confirm(module: &ModuleHarness) -> u64 {
                let requests: Vec<_> = module.confirm_requests().collect();
                assert_eq!(requests.len(), 1, "{requests:?}");
                let (corr, request) = &requests[0];
                assert_eq!(
                    request.summary,
                    "create assistant Fonso \"Ada\" with tag \"helper\""
                );
                assert_eq!((request.route_channel, request.route_epoch), DIRECT);
                assert_eq!(
                    (request.kind.as_ref(), request.operation.as_deref()),
                    (Some(&OperatorConfirmKind::Operation), Some("agent.create"))
                );
                *corr
            }

            fn cancels(module: &ModuleHarness) -> Vec<(u16, u32, u64, usize)> {
                module
                    .observed_frames()
                    .iter()
                    .filter(|frame| frame.header.ty == FrameType::Cancel)
                    .map(|frame| {
                        let h = &frame.header;
                        (h.channel, h.epoch, h.corr, frame.body.len())
                    })
                    .collect()
            }

            fn error(reply: &Frame) -> Value {
                assert_eq!(
                    reply.header.ty,
                    FrameType::Error,
                    "{}",
                    String::from_utf8_lossy(&reply.body)
                );
                serde_json::from_slice(&reply.body).unwrap()
            }

            #[tokio::test]
            async fn confirmed_direct_create_commits_with_the_exact_summary_and_route() {
                let mut f = Fixture::new("served-confirmed");
                let (mut module, route, served) = start(&mut f, [OperatorAnswer::Confirmed]).await;
                let generation = f.store().generation().unwrap();
                let reply = create(&mut module, route).await;
                assert_eq!(
                    reply.header.ty,
                    FrameType::Response,
                    "{}",
                    String::from_utf8_lossy(&reply.body)
                );
                let agent = id(&reply.body);
                one_confirm(&module);
                finish(&mut module, &served).await;
                assert!(
                    cancels(&module).is_empty(),
                    "a confirmed prompt is not withdrawn"
                );
                let journal = rows(&f);
                assert_eq!(journal.len(), 1);
                assert_eq!(journal[0].op, "agent.create");
                assert_eq!(journal[0].principal.as_deref(), Some("direct"));
                let payload: Value = serde_json::from_str(&journal[0].payload_json).unwrap();
                assert_eq!(payload["operator_confirmed"], true);
                assert_wild_avatar(&payload["entry"]["row"]["avatar"]);
                assert_eq!(
                    serde_json::to_value(f.store().agent_row(&agent).unwrap().unwrap().avatar)
                        .unwrap(),
                    payload["entry"]["row"]["avatar"]
                );
                assert!(f.store().generation().unwrap() > generation);
                assert!(serde_json::to_string(&f.store().agent_snapshot().unwrap())
                    .unwrap()
                    .contains(&agent));
            }

            #[tokio::test]
            async fn routine_edits_confirm_by_name_but_agent_dispose_uses_plain_confirmation() {
                let mut f = Fixture::new("served-routine-confirms");
                let (mut module, route, served) =
                    start(&mut f, std::iter::repeat_n(OperatorAnswer::Confirmed, 8)).await;
                let reply = create(&mut module, route).await;
                assert_eq!(reply.header.ty, FrameType::Response);
                let agent = id(&reply.body);
                one_confirm(&module);

                let profile = (
                    "user.set",
                    json!({"field":"name","value":"Mira","request_key":"set-user-name"}),
                );
                for (prior, (method, params)) in
                    (1..).zip(methods(&agent).into_iter().chain([profile]))
                {
                    let reply = call(&mut module, route, method, params).await;
                    assert_eq!(
                        reply.header.ty,
                        FrameType::Response,
                        "{method}: {}",
                        String::from_utf8_lossy(&reply.body)
                    );
                    let requests: Vec<_> = module.confirm_requests().skip(prior).collect();
                    assert_eq!(requests.len(), 1, "{method}: {requests:?}");
                    let (_, request) = &requests[0];
                    let expected = if method == "agent.dispose" {
                        (None, None)
                    } else {
                        (Some(&OperatorConfirmKind::Operation), Some(method))
                    };
                    assert_eq!(
                        (request.kind.as_ref(), request.operation.as_deref()),
                        expected,
                        "{method}"
                    );
                    assert_eq!(
                        (request.route_channel, request.route_epoch),
                        DIRECT,
                        "{method}"
                    );
                }
                finish(&mut module, &served).await;
            }

            #[tokio::test]
            async fn folder_writes_send_named_operation_confirms_on_the_incoming_route() {
                let mut f = Fixture::new("served-folder-confirms");
                let (mut module, route, served) =
                    start(&mut f, std::iter::repeat_n(OperatorAnswer::Confirmed, 8)).await;
                let checkout = |name| {
                    let path = f.dir.join(name);
                    std::fs::create_dir_all(path.join(".git")).unwrap();
                    std::fs::write(path.join(".git/config"), "[core]\n").unwrap();
                    crate::tests::canonical_test_path(path)
                };
                let root = checkout("checkout");
                let added = checkout("added");
                let attached = checkout("attached");
                let workspace = f.dir.join("workspace");
                std::fs::create_dir(&workspace).unwrap();
                let workspace = crate::tests::canonical_test_path(workspace);
                let mut confirms = 0;
                for (method, params) in [
                    (
                        "register",
                        json!({"projectId":"pj-P","name":"Project","roots":[root],"workspaceId":"W"}),
                    ),
                    ("unapprove_root", json!({"root":root})),
                    ("approve_root", json!({"root":root})),
                    ("unapprove_project", json!({"canonicalRoot":root})),
                    ("approve_project", json!({"canonicalRoot":root})),
                    ("unapprove_project", json!({"canonicalRoot":root})),
                    (
                        "approve_projects",
                        json!({"canonicalRoots":[root],"expected":[{"projectId":"pj-P","root":root}]}),
                    ),
                    ("add_root", json!({"projectId":"pj-P","root":added})),
                    (
                        "set_workspace_root",
                        json!({"workspaceId":"W","root":workspace}),
                    ),
                    ("unapprove_workspace_root", json!({"workspaceId":"W"})),
                    ("approve_workspace_root", json!({"workspaceId":"W"})),
                    (
                        "attach_root",
                        json!({"projectId":"pj-P","path":attached,"label":"extra"}),
                    ),
                ] {
                    if method == "attach_root" {
                        // Attach can only match a root key from a shared project.
                        state(&f, "enabled");
                        f.store().apply_entry("fixture.root_key", "{}", "test", None, |tx| {
                            tx.execute("INSERT INTO project_root_key (project_id,kind,root_key,created_at) VALUES ('pj-P','label','extra',1)", [])?;
                            Ok(())
                        }).unwrap();
                    }
                    let reply = call(&mut module, route, method, params).await;
                    assert_eq!(
                        reply.header.ty,
                        FrameType::Response,
                        "{method}: {}",
                        String::from_utf8_lossy(&reply.body)
                    );
                    let requests: Vec<_> = module.confirm_requests().skip(confirms).collect();
                    if method.starts_with("unapprove_") {
                        assert!(requests.is_empty(), "{method}: {requests:?}");
                    } else {
                        assert_eq!(requests.len(), 1, "{method}: {requests:?}");
                        let (_, request) = &requests[0];
                        assert_eq!(
                            request.kind,
                            Some(OperatorConfirmKind::Operation),
                            "{method}"
                        );
                        assert_eq!(request.operation.as_deref(), Some(method));
                        assert_eq!(
                            (request.route_channel, request.route_epoch),
                            DIRECT,
                            "{method}"
                        );
                        confirms += 1;
                    }
                }
                assert_eq!(confirms, 8);
                finish(&mut module, &served).await;
            }

            #[tokio::test]
            async fn checked_folder_approvals_use_one_plain_confirm_on_the_asking_route() {
                let mut f = Fixture::new("served-checked-folder-confirms");
                let (mut module, direct, served) =
                    start(&mut f, std::iter::repeat_n(OperatorAnswer::Confirmed, 8)).await;
                let root = f.dir.join("checkout");
                std::fs::create_dir_all(root.join(".git")).unwrap();
                std::fs::write(root.join(".git/config"), "[core]\n").unwrap();
                let root = crate::tests::canonical_test_path(root);
                let workspace = f.dir.join("workspace");
                std::fs::create_dir(&workspace).unwrap();
                let workspace = crate::tests::canonical_test_path(workspace);
                for (method, params) in [
                    (
                        "register",
                        json!({"projectId":"pj-P","name":"Project","roots":[root],"workspaceId":"W"}),
                    ),
                    (
                        "set_workspace_root",
                        json!({"workspaceId":"W","root":workspace}),
                    ),
                ] {
                    let reply = call(&mut module, direct, method, params).await;
                    assert_eq!(
                        reply.header.ty,
                        FrameType::Response,
                        "{method}: {}",
                        String::from_utf8_lossy(&reply.body)
                    );
                }

                let reply = call(&mut module, direct, "enumerate", json!({})).await;
                let enumerated: Value = serde_json::from_slice(&reply.body).unwrap();
                let epoch = enumerated["result"]["projects"][0]["rootRecords"][0]
                    ["registrationEpoch"]
                    .as_str()
                    .expect("the registered project root is bound");
                let file_id = enumerated["result"]["workspaces"][0]["fileId"]
                    .as_str()
                    .expect("the workspace root has a file ID");

                let mut routes = Vec::new();
                for (label, key, stamp) in [
                    ("desktop", (80, 1), crate::tests::app_stamp()),
                    ("phone", (81, 1), crate::tests::phone_stamp(None)),
                ] {
                    let route = module
                        .bind_route(
                            RouteBindRequest::new(
                                RouteHandle::detached(key.0, key.1),
                                RouteTarget::ToolProvider {
                                    module_id: MODULE_ID.into(),
                                },
                                BindIdentity::new("paired-device", "test"),
                            )
                            .with_principal(crate::tests::reserved("callosum"))
                            .with_scope(stamp),
                        )
                        .await;
                    routes.push((label, key, route));
                }
                // The daemon can skip some named confirmations on Direct routes.
                routes.push(("direct", DIRECT, direct));

                let mut confirms = module.confirm_requests().count();
                for (label, key, route) in routes {
                    for (method, params, stale, unapprove, root_ref) in [
                        (
                            "approve_root_confirmed",
                            json!({"root":root,"expected_registration_epoch":epoch}),
                            json!({"root":root,"expected_registration_epoch":"ffffffffffffffffffffffffffffffff"}),
                            "unapprove_root",
                            json!({"root":root}),
                        ),
                        (
                            "approve_workspace_root_confirmed",
                            json!({"workspaceId":"W","expected_file_id":file_id}),
                            json!({"workspaceId":"W","expected_file_id":"unix:999:999"}),
                            "unapprove_workspace_root",
                            json!({"workspaceId":"W"}),
                        ),
                    ] {
                        let reply = call(&mut module, direct, unapprove, root_ref.clone()).await;
                        assert_eq!(reply.header.ty, FrameType::Response, "{unapprove}");
                        for (params, code) in [
                            (stale, "operator_approval_stale"),
                            (root_ref, "invalid_params"),
                        ] {
                            let reply = call(&mut module, route, method, params).await;
                            assert_eq!(error(&reply)["code"], code, "{label}: {method}");
                            assert_eq!(
                                module.confirm_requests().count(),
                                confirms,
                                "{label}: {method} prompted before refusing {code}"
                            );
                        }
                        let reply = call(&mut module, route, method, params).await;
                        assert_eq!(
                            reply.header.ty,
                            FrameType::Response,
                            "{label}: {method}: {}",
                            String::from_utf8_lossy(&reply.body)
                        );
                        let requests: Vec<_> = module.confirm_requests().skip(confirms).collect();
                        assert_eq!(requests.len(), 1, "{label}: {method}: {requests:?}");
                        let (_, request) = &requests[0];
                        assert_eq!(
                            (request.route_channel, request.route_epoch),
                            key,
                            "{label}: {method}"
                        );
                        assert_eq!(
                            (request.kind.as_ref(), request.operation.as_deref()),
                            (None, None),
                            "{label}: {method}"
                        );
                        confirms += 1;
                    }
                }
                finish(&mut module, &served).await;
            }

            #[tokio::test]
            async fn workspace_approval_expected_root_binds_the_path_before_prompting() {
                let mut f = Fixture::new("served-expected-workspace-root");
                let (mut module, direct, served) = start(&mut f, [OperatorAnswer::Confirmed]).await;
                let store = f.store();
                store
                    .with_principal("direct")
                    .create_workspace_at(
                        entorhinal_core::CreateWorkspaceRequest {
                            workspace_id: "W".into(),
                            name: "Studio".into(),
                        },
                        700,
                    )
                    .unwrap();
                let old = f.dir.join("original");
                let moved = f.dir.join("moved");
                std::fs::create_dir(&old).unwrap();
                let old = crate::tests::canonical_test_path(old);
                let set_root = |root: &Path| {
                    store
                        .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
                            workspace_id: "W".into(),
                            root: Some(root.to_str().unwrap().into()),
                            ..Default::default()
                        })
                        .unwrap();
                };
                set_root(&old);
                let file_id = || {
                    store
                        .enumerate(Some("W"))
                        .unwrap()
                        .workspaces
                        .remove(0)
                        .file_id
                        .unwrap()
                };
                let original_file_id = file_id();
                std::fs::rename(&old, &moved).unwrap();
                let moved = crate::tests::canonical_test_path(moved);
                set_root(&moved);
                assert_eq!(file_id(), original_file_id);

                let method = workspace_approval::APPROVE_CONFIRMED;
                let params = |root: &str| json!({"workspaceId":"W", "expected_file_id":original_file_id, "expected_root":root});
                let reply = call(&mut module, direct, method, params(old.to_str().unwrap())).await;
                let refusal = error(&reply);
                assert_eq!(refusal["code"], "operator_approval_stale");
                assert_eq!(
                    refusal["message"],
                    "the workspace root path does not match the request"
                );
                assert_eq!(refusal["detail"], json!({"expected":old, "current":moved}));
                assert_eq!(module.confirm_requests().count(), 0);

                for blank in ["", " \t\u{2003}"] {
                    let reply = call(&mut module, direct, method, params(blank)).await;
                    assert_eq!(error(&reply)["code"], "invalid_params");
                    assert_eq!(module.confirm_requests().count(), 0);
                }

                let reply =
                    call(&mut module, direct, method, params(moved.to_str().unwrap())).await;
                assert_eq!(reply.header.ty, FrameType::Response);
                let approved: Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(approved["result"]["root"], json!(moved));
                assert_eq!(approved["result"]["approval"]["state"], "approved");
                assert_eq!(module.confirm_requests().count(), 1);
                drop(store);
                finish(&mut module, &served).await;
            }

            #[tokio::test]
            async fn retired_checked_folder_approval_names_are_unknown() {
                let mut f = Fixture::new("served-retired-folder-approvals");
                let (mut module, route, served) = start(&mut f, []).await;
                for method in ["approve_root_checked", "approve_workspace_root_checked"] {
                    let reply = call(&mut module, route, method, json!({})).await;
                    assert_eq!(error(&reply)["code"], "unknown_method", "{method}");
                }
                assert_eq!(module.confirm_requests().count(), 0);
                finish(&mut module, &served).await;
            }

            #[tokio::test]
            async fn every_scripted_refusal_maps_to_its_code_and_writes_nothing() {
                let declined = (
                    "operator_declined",
                    "Not changed. You declined Verify it's you.",
                );
                let unavailable = (
                    "operator_presence_unavailable",
                    "Not changed. Verifying it's you didn't complete.",
                );
                let refused = |refusal| OperatorAnswer::Refused {
                    refusal,
                    reason: "scripted refusal".into(),
                };
                let presence = |reason: &str| OperatorAnswer::Refused {
                    refusal: OperatorRefusal::PresenceUnavailable,
                    reason: reason.into(),
                };
                for (answer, (code, message)) in [
                    (refused(OperatorRefusal::Declined), declined),
                    (refused(OperatorRefusal::PresenceUnavailable), unavailable),
                    (refused(OperatorRefusal::SummaryInvalid), unavailable),
                    (refused(OperatorRefusal::NotPermitted), unavailable),
                    (presence("unsupported_platform"), unavailable),
                    (presence("timeout"), unavailable),
                    (presence("operator_prompt_setup_required"), unavailable),
                    (presence("app_only"), unavailable),
                    (presence("no_key"), unavailable),
                    (presence("not_connected"), unavailable),
                    (presence("timed_out"), unavailable),
                    (presence("withdrawn"), unavailable),
                    (
                        OperatorAnswer::UnknownOp,
                        (
                            "operator_presence_unavailable",
                            "This computer's daemon can't ask you to verify it's you.",
                        ),
                    ),
                ] {
                    let label = format!("{answer:?}");
                    // subc-client-rs 0.50.2 exposes the paired-device reasons as
                    // their own variants, which pass through; its `timed_out`
                    // collapses into the long-standing `timeout` spelling
                    // rather than renaming it.
                    let expected_reason = match &answer {
                        OperatorAnswer::Refused { reason, .. }
                            if matches!(
                                reason.as_str(),
                                "unsupported_platform"
                                    | "timeout"
                                    | "operator_prompt_setup_required"
                                    | "app_only"
                                    | "no_key"
                                    | "not_connected"
                                    | "withdrawn"
                            ) =>
                        {
                            Some(reason.clone())
                        }
                        OperatorAnswer::Refused { reason, .. } if reason == "timed_out" => {
                            Some("timeout".to_owned())
                        }
                        _ => None,
                    };
                    let mut f = Fixture::new("served-refused");
                    let (mut module, route, served) = start(&mut f, [answer]).await;
                    let before = image(&f);
                    let body = error(&create(&mut module, route).await);
                    assert_eq!(
                        (body["code"].as_str(), body["message"].as_str()),
                        (Some(code), Some(message)),
                        "{label}"
                    );
                    assert_eq!(
                        body["detail"]["reason"].as_str(),
                        expected_reason.as_deref(),
                        "{label}"
                    );
                    one_confirm(&module);
                    finish(&mut module, &served).await;
                    assert!(
                        cancels(&module).is_empty(),
                        "{label}: a refused prompt is not withdrawn"
                    );
                    assert_eq!(image(&f), before, "{label}");
                    assert!(rows(&f).is_empty(), "{label}");
                }
            }

            /// The harness cannot close a route, so this drives the other
            /// withdrawal: the stand-in never answers and entorhinal's own
            /// receipt-relative bound expires before the SDK's 290-second one.
            #[tokio::test(start_paused = true)]
            async fn unanswered_prompt_is_withdrawn_at_the_operator_bound() {
                let mut f = Fixture::new("served-unanswered");
                let (mut module, route, served) = start(&mut f, [OperatorAnswer::NoAnswer]).await;
                let before = image(&f);
                let sent = Instant::now();
                let body = json!({"method":"agent.create","params":new_request("served")});
                let corr = module
                    .send_request(route, serde_json::to_vec(&body).unwrap())
                    .await;
                let frame = module.next_frame().await.unwrap();
                assert_eq!(
                    (frame.header.channel, frame.header.ty),
                    (0, FrameType::Request)
                );
                let confirm = one_confirm(&module);
                tokio::time::advance(OPERATOR_BOUND + TIMER_TICK).await;
                let body = error(&module.read_reply(route, corr).await);
                assert_eq!(body["code"], "operator_declined");
                // The SDK's own 290-second deadline would have answered
                // operator_presence_unavailable; this proves entorhinal's bound won.
                let waited = Instant::now() - sent;
                assert!(
                    waited >= OPERATOR_BOUND && waited < Duration::from_secs(290),
                    "{waited:?}"
                );
                finish(&mut module, &served).await;
                assert_eq!(cancels(&module), [(0, 0, confirm, 0)]);
                assert_eq!(image(&f), before);
                assert!(rows(&f).is_empty());
            }
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ApproveRootConfirmedRequest {
    root: String,
    expected_registration_epoch: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ApproveWorkspaceRootConfirmedRequest {
    #[serde(rename = "workspaceId")]
    workspace_id: String,
    expected_file_id: String,
    #[serde(default)]
    expected_root: Option<String>,
}

#[derive(Clone)]
struct InstallTargetWrite {
    change: super::catalog_install_target::Change,
    proposal: Option<Box<super::catalog_install_target::Proposal>>,
    membership: Option<super::catalog_install_target::InstallMembership>,
}

#[derive(Clone)]
enum Write {
    AdoptOrphans(Arc<super::head_handover::Adoption>),
    PlacementBackfill(entorhinal_core::placement::BackfillRequest),
    ManifestAvatar(Arc<agent_ops::AvatarBatchApproval>, usize),
    Retire(Arc<agent_ops::RetirementBatchApproval>, usize),
    Consent(
        entorhinal_core::agent::consent::ConsentWrite,
        Box<entorhinal_core::agent::consent::ConsentCommit>,
    ),
    Folder(FolderWrite, Option<Box<FolderPlan>>),
    WorkspaceRoot(WorkspaceRootWrite, Option<Box<WorkspaceRootPlan>>),
    Domain(entorhinal_core::SetProjectDomainRequest),
    SeedDomain(entorhinal_core::SetProjectDomainRequest),
    Pack(
        entorhinal_core::project_pack::Request,
        Option<Box<entorhinal_core::project_pack::Plan>>,
    ),
    Assign(
        WorkspaceAssignmentRequest,
        Option<Box<WorkspaceAssignmentPlan>>,
    ),
    Upgrade(UpgradeImplicitRequest),
    ConfirmedRemove(
        Box<(
            entorhinal_core::project_remove::Request,
            entorhinal_core::project_remove::Computers,
        )>,
    ),
    Seed(SeedImportRequest),
    RefreshKey(entorhinal_core::RefreshRootKeyRequest),
    MoveRoot(entorhinal_core::MoveRootToNewProjectRequest),
    Agent(String, Value),
    /// The new member name, and the computer name Callosum reported when the
    /// operator chose it.
    Member(entorhinal_core::shared_entry::MemberName, Option<String>),
    InstallTarget(Box<InstallTargetWrite>),
    User(entorhinal_core::user_profile::UserSetRequest),
    AutoUpdates(entorhinal_core::catalog_auto_updates::SetRequest, String),
    /// A new workspace from a confirmed batch, with its derived request key.
    CreateWorkspace(CreateWorkspaceRequest, String),
    Creation(
        Box<entorhinal_core::record_creation::Creation>,
        Option<String>,
        Option<String>,
    ),
}

/// One write of a batch that the operator already confirmed as a whole.
pub(super) enum BatchEntry {
    Workspace(CreateWorkspaceRequest, String),
    Project(RegisterRequest),
}

pub(super) enum EntryFailure {
    /// The registry refused this entry; the rest of the batch can continue.
    Refused(HandlerError),
    /// The outcome is unknown, or the fault is unrelated to this entry. The
    /// batch stops so that a retry can finish it.
    Interrupted(HandlerError),
}

/// Whether an error describes the store, the hub or the route rather than the
/// entry being written.
fn interrupts_batch(error: &HandlerError) -> bool {
    let code = error.code.as_str();
    let transient = error
        .detail
        .as_ref()
        .is_some_and(|detail| detail["class"] == "transient" || detail["retryable"] == true);
    transient
        || ["hub_", "identity_log_", "epoch_", "member"]
            .iter()
            .any(|prefix| code.starts_with(prefix))
        || matches!(
            code,
            "storage_error"
                | "store_unavailable"
                | "storage_unavailable"
                | "store_from_another_machine"
                | "catalog_timeout"
                | "head_moved"
                | "revision_moved"
                | "record_invalid"
                | "signature_invalid"
                | "writer_unknown"
                | "vault_unavailable"
                | "local_identity_unavailable"
                | "invalid_reply"
                | "request_key_conflict"
                | "request_key_reused_across_ops"
                | "busy"
                | "deadline_exceeded"
                | "route_closed"
                | "module_draining"
                | "operator_declined"
                | "operator_presence_unavailable"
                | "encode_failed"
                | "decode_failed"
        )
}

impl Write {
    /// Add what this computer still has to do itself when the shared entry
    /// lands, taken from the request: neither the entry nor its reply says it.
    fn keep_local_intent(&self, preview: HubPreview) -> Result<HubPreview, HandlerError> {
        Ok(match (preview, self) {
            (HubPreview::Shared(body, local), Self::Member(_, callosum_name)) => {
                let local = local.with_callosum_name(callosum_name.clone());
                HubPreview::Shared(body, Box::new(local))
            }
            (HubPreview::Shared(body, local), Self::MoveRoot(request)) => {
                HubPreview::Shared(body, Box::new(local.with_root_transfer(request)?))
            }
            (preview, _) => preview,
        })
    }

    fn folder_access_paths(&self) -> Option<&[String]> {
        Some(match self {
            Self::Folder(FolderWrite::Register(req), _) => &req.roots,
            Self::Folder(FolderWrite::Add(req), _) => std::slice::from_ref(&req.root),
            Self::Folder(FolderWrite::Attach(req), _) => std::slice::from_ref(&req.path),
            Self::Folder(
                FolderWrite::Approve { path, .. } | FolderWrite::ApproveChecked { path, .. },
                _,
            ) => std::slice::from_ref(path),
            Self::Folder(FolderWrite::ApproveProjects(req), _) => req.canonical_roots(),
            Self::WorkspaceRoot(WorkspaceRootWrite::Set(req), _) => req.root.as_slice(),
            Self::WorkspaceRoot(..) => &[],
            _ => return None,
        })
    }

    fn decode(method: &str, params: Value) -> Result<Self, HandlerError> {
        Ok(match method {
            "placement.backfill" => {
                Self::PlacementBackfill(serde_json::from_value(params).map_err(invalid_params)?)
            }
            super::user_profile::SET => Self::User(super::user_profile::decode_set(params)?),
            super::catalog_install_target::SET => {
                Self::InstallTarget(Box::new(InstallTargetWrite {
                    change: super::catalog_install_target::Change::decode_operator(params)?,
                    proposal: None,
                    membership: None,
                }))
            }
            "project.set_domain" => {
                Self::Domain(serde_json::from_value(params).map_err(invalid_params)?)
            }
            super::project_pack::SET | super::project_pack::CLEAR => {
                Self::Pack(super::project_pack::decode(method, params)?, None)
            }
            "set_workspace_root" => Self::WorkspaceRoot(
                WorkspaceRootWrite::Set(serde_json::from_value(params).map_err(invalid_params)?),
                None,
            ),
            workspace_approval::APPROVE => Self::WorkspaceRoot(
                WorkspaceRootWrite::Approve(
                    serde_json::from_value(params).map_err(invalid_params)?,
                ),
                None,
            ),
            workspace_approval::APPROVE_CONFIRMED => {
                let req: ApproveWorkspaceRootConfirmedRequest =
                    serde_json::from_value(params).map_err(invalid_params)?;
                if req
                    .expected_root
                    .as_ref()
                    .is_some_and(|root| root.trim().is_empty())
                {
                    return Err(HandlerError::new(
                        "invalid_params",
                        "expected_root must not be blank",
                    ));
                }
                Self::WorkspaceRoot(
                    WorkspaceRootWrite::ApproveChecked {
                        workspace_id: req.workspace_id,
                        expected_file_id: req.expected_file_id,
                        expected_root: req.expected_root,
                    },
                    None,
                )
            }
            "register" => Self::Folder(
                FolderWrite::Register(serde_json::from_value(params).map_err(invalid_params)?),
                None,
            ),
            "approve_projects" => Self::Folder(
                FolderWrite::ApproveProjects(
                    serde_json::from_value(params).map_err(invalid_params)?,
                ),
                None,
            ),
            "approve_root" | "approve_project" => {
                let project = method == "approve_project";
                let (path, actor) = if project {
                    let req: super::ProjectApprovalParams =
                        serde_json::from_value(params).map_err(invalid_params)?;
                    (req.canonical_root, req.actor)
                } else {
                    let req: super::RootApprovalParams =
                        serde_json::from_value(params).map_err(invalid_params)?;
                    (req.root, req.actor)
                };
                Self::Folder(
                    FolderWrite::Approve {
                        path,
                        actor: actor.unwrap_or_else(|| "operator".into()),
                        project,
                    },
                    None,
                )
            }
            "approve_root_confirmed" => {
                let req: ApproveRootConfirmedRequest =
                    serde_json::from_value(params).map_err(invalid_params)?;
                Self::Folder(
                    FolderWrite::ApproveChecked {
                        path: req.root,
                        expected_registration_epoch: req.expected_registration_epoch,
                    },
                    None,
                )
            }
            "assign_workspace" => Self::Assign(
                serde_json::from_value(params).map_err(invalid_params)?,
                None,
            ),
            "upgrade_implicit" => {
                Self::Upgrade(serde_json::from_value(params).map_err(invalid_params)?)
            }
            "seed_import" => Self::Seed(serde_json::from_value(params).map_err(invalid_params)?),
            "add_root" => Self::Folder(
                FolderWrite::Add(serde_json::from_value(params).map_err(invalid_params)?),
                None,
            ),
            "remove_root" => Self::Folder(
                FolderWrite::Remove(serde_json::from_value(params).map_err(invalid_params)?),
                None,
            ),
            "refresh_root_key" => {
                Self::RefreshKey(serde_json::from_value(params).map_err(invalid_params)?)
            }
            "attach_root" => Self::Folder(
                FolderWrite::Attach(serde_json::from_value(params).map_err(invalid_params)?),
                None,
            ),
            "move_root_to_new_project" => {
                Self::MoveRoot(serde_json::from_value(params).map_err(invalid_params)?)
            }
            super::member::SET_NAME => Self::Member(
                serde_json::from_value(params).map_err(invalid_params)?,
                None,
            ),
            op => Self::Agent(op.into(), params),
        })
    }
    fn probe(
        &self,
        store: &RegistryStore,
        op: &str,
        principal: &str,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        let key = match self {
            Self::AdoptOrphans(adoption) => Some(adoption.request_key.as_str()),
            Self::PlacementBackfill(r) => r.request_key.as_deref(),
            Self::User(req) => return store.probe_user_set(req).map_err(Into::into),
            Self::AutoUpdates(..) => unreachable!("automatic updates probe before confirmation"),
            Self::ManifestAvatar(approval, index) => return approval.probe(store, *index),
            Self::Retire(approval, index) => {
                return Ok(approval.plan.probe_entry(store, *index)?)
            }
            Self::Consent(_, commit) => {
                let row = store.consent_request(&commit.request.identity)?;
                if let Some(row) = row {
                    if row.args_digest != commit.request.args_digest {
                        return Err(HandlerError::new(
                            "request_key_conflict",
                            "request key has different arguments",
                        ));
                    }
                    if row.state != entorhinal_core::agent::consent::RequestState::Awaiting {
                        return serde_json::to_vec(&json!({"result":row.outcome}))
                            .map(Some)
                            .map_err(invalid_params);
                    }
                }
                return Ok(None);
            }
            Self::Domain(r) | Self::SeedDomain(r) => Some(r.request_key.as_str()),
            Self::Pack(..) => return Ok(None),
            Self::Folder(r, _) => r.request_key(),
            Self::WorkspaceRoot(r, _) => r.request_key(),
            Self::Assign(r, _) => return Ok(r.cached(store)?),
            Self::CreateWorkspace(_, key) => Some(key.as_str()),
            Self::Creation(creation, _, digest) => {
                return Ok(creation.cached(store, digest.as_deref())?)
            }
            Self::Upgrade(r) => r.request_key.as_deref(),
            Self::ConfirmedRemove(removal) => return Ok(store.confirmed_removal_cache(&removal.0)?),
            Self::Seed(r) => r.request_key.as_deref(),
            Self::RefreshKey(_) => None,
            Self::MoveRoot(_) => None,
            Self::Member(..) => None,
            Self::InstallTarget(write) => Some(write.change.request_key.as_str()),
            Self::Agent(op, params) => {
                return store
                    .with_principal(principal)
                    .probe_agent_mutation(op, params.clone())
                    .map_err(Into::into)
            }
        };
        store.shared_request_cache(op, key).map_err(storage_error)
    }
    fn run(
        self,
        store: &RegistryStore,
        principal: &str,
        now: i64,
        agent_id: &str,
        avatar: Option<entorhinal_core::agent::StoredAgentAvatar>,
        approval: Option<&OperatorApproval>,
    ) -> Result<Vec<u8>, HandlerError> {
        let confirmation = if matches!(&self, Self::Domain(_)) && principal == "reserved:callosum" {
            required_confirmation(approval)
        } else {
            placement_confirmation(principal, approval)
        };
        let writer = store
            .with_principal(principal)
            .with_create_avatar(avatar)
            .with_confirmation(confirmation);
        match self {
            Self::AdoptOrphans(adoption) => return adoption.apply_shared(store, now),
            Self::PlacementBackfill(r) => writer.placement_backfill(r, now),
            Self::User(req) => writer.user_set(req, now, approval),
            Self::AutoUpdates(req, computer) => {
                writer.set_catalog_auto_updates(&req, &computer, now)
            }
            Self::ManifestAvatar(approval, index) => return approval.apply(store, index, now),
            Self::Retire(approval, index) => return approval.apply(store, index, now),
            Self::Consent(plan, commit) => {
                return writer
                    .with_consent_commit(*commit)
                    .apply_consent_write(&plan, now)
                    .map_err(Into::into)
            }
            Self::Domain(r) => writer.set_project_domain_at(r, now),
            Self::SeedDomain(r) => writer.seed_project_domain_at(r, now),
            Self::Pack(_, plan) => {
                let plan = plan.ok_or_else(|| {
                    HandlerError::new(
                        "operator_presence_unavailable",
                        "project packs require the served operator confirmation path",
                    )
                })?;
                writer.write_project_pack(&plan, approval, now)
            }
            Self::Folder(r, plan) => {
                let plan = plan.ok_or_else(|| {
                    HandlerError::new(
                        "operator_presence_unavailable",
                        "folder write requires the served operator confirmation path",
                    )
                })?;
                r.commit(&writer, &plan, now)
            }
            Self::WorkspaceRoot(r, plan) => {
                let plan = plan.ok_or_else(|| {
                    HandlerError::new(
                        "operator_presence_unavailable",
                        "workspace root approval requires the served operator confirmation path",
                    )
                })?;
                r.commit(&writer, &plan, now)
            }
            Self::InstallTarget(write) => {
                let InstallTargetWrite {
                    change,
                    proposal,
                    membership,
                } = *write;
                let approval = proposal.ok_or_else(|| {
                    HandlerError::new(
                        "operator_approval_required",
                        "computer install change was not confirmed",
                    )
                })?;
                let membership = membership.expect("installed edit has a membership source");
                let shared = store.hub_log_base()?.is_some();
                membership.with(shared, |membership| {
                    approval.apply(&writer, change, membership, now)
                })
            }
            Self::Assign(r, Some(plan)) => r.commit(writer, *plan, now),
            Self::Assign(r, None) => writer.assign_workspace_request_at(r, now),
            Self::Upgrade(r) => writer.upgrade_implicit_at(r, now),
            Self::ConfirmedRemove(removal) => {
                if approval.is_none() {
                    return Err(HandlerError::new(
                        "operator_presence_unavailable",
                        "removal requires operator confirmation",
                    ));
                }
                writer.confirmed_remove_at(&removal.0, &removal.1, now)
            }
            Self::Seed(r) => writer.seed_import_at(r, now),
            Self::RefreshKey(r) => writer.refresh_root_key_at(r, now),
            Self::MoveRoot(r) => writer.move_root_to_new_project_at(r, now),
            Self::CreateWorkspace(r, key) => writer.create_workspace_keyed_at(r, Some(&key), now),
            Self::Creation(creation, workspace, digest) => {
                if approval.is_none() {
                    return Err(HandlerError::new(
                        "operator_presence_unavailable",
                        "creation requires operator confirmation",
                    ));
                }
                creation.commit(&writer, workspace.as_deref(), digest.as_deref(), now)
            }
            Self::Member(name, callosum_name) => {
                return store
                    .set_member_name_seen(name, callosum_name.as_deref(), principal)
                    .map_err(Into::into)
            }
            Self::Agent(op, params) => {
                return writer
                    .agent_mutation_with_approval(
                        &op,
                        params,
                        now,
                        (!agent_id.is_empty()).then_some(agent_id),
                        approval,
                    )
                    .map_err(Into::into)
            }
        }
        .map_err(storage_error)
    }
}

fn storage_error(error: entorhinal_core::RegistryError) -> HandlerError {
    match error {
        error if error.is_damaged() => super::store_damage::refusal(),
        RegistryError::Domain {
            code,
            message,
            detail,
        } => HandlerError {
            message: if code == "store_from_another_machine" {
                super::store_origin::FOREIGN_MESSAGE.into()
            } else {
                message
            },
            code,
            detail,
        },
        error => HandlerError::new("storage_error", error.to_string()),
    }
}

pub(super) fn placement_confirmation(
    principal: &str,
    approval: Option<&OperatorApproval>,
) -> entorhinal_core::agent::PlacementConfirmation {
    use entorhinal_core::agent::PlacementConfirmation;
    if principal != "direct" {
        PlacementConfirmation::NotRequired
    } else {
        required_confirmation(approval)
    }
}

fn required_confirmation(
    approval: Option<&OperatorApproval>,
) -> entorhinal_core::agent::PlacementConfirmation {
    use entorhinal_core::agent::PlacementConfirmation;
    approval.cloned().map_or(
        PlacementConfirmation::NoPrompt,
        PlacementConfirmation::Approved,
    )
}

pub(super) fn draw_agent_id() -> Result<String, HandlerError> {
    let mut random = [0u8; 8];
    getrandom::getrandom(&mut random)
        .map_err(|e| HandlerError::new("storage_error", e.to_string()))?;
    Ok(format!("agent_{}", log_client::encode_hex(&random)))
}

pub(super) fn draw_agent_avatar() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError>
{
    let mut random = [0u8; 16_384];
    getrandom::getrandom(&mut random)
        .map_err(|e| HandlerError::new("storage_error", e.to_string()))?;
    Ok(entorhinal_core::agent::StoredAgentAvatar {
        genome: log_client::encode_hex(&random),
        avatar_type: "creature.wild".into(),
        version: Some(6),
    })
}

#[cfg(test)]
pub(super) fn assert_wild_avatar(avatar: &Value) {
    assert_eq!(avatar["type"], "creature.wild");
    assert_eq!(avatar["version"], 6);
    let genome = avatar["genome"]
        .as_str()
        .expect("a create must carry an avatar genome");
    assert_eq!(genome.len(), 32_768);
    assert!(genome
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
}

impl From<RegistryError> for HandlerError {
    fn from(error: RegistryError) -> Self {
        storage_error(error)
    }
}

pub(super) fn shared_candidate(op: &str) -> bool {
    matches!(
        op,
        "project.set_domain"
            | super::project_pack::SET
            | super::project_pack::CLEAR
            | super::project_pack::SET_DEFAULT
            | super::catalog_install_target::SET
            | "placement.backfill"
            | "user.set"
            | "register"
            | "create_workspace"
            | "assign_workspace"
            | "upgrade_implicit"
            | super::project_remove::PROJECT
            | super::project_remove::WORKSPACE
            | super::project_remove::MERGE
            | "seed_import"
            | "add_root"
            | "refresh_root_key"
            | "attach_root"
            | "move_root_to_new_project"
            | "member.set_name"
    ) || (agent_ops::MUTATING_METHODS.contains(&op) && op != "agent.import")
}

fn bootstrap_fence(
    store: &RegistryStore,
    state: &str,
    request: &WireRequest,
) -> Result<(), HandlerError> {
    if !matches!(state, "enabling" | "joining") {
        return Ok(());
    }
    if shared_candidate(&request.method)
        || matches!(
            request.method.as_str(),
            "agent.import" | "set_workspace_root"
        )
    {
        return Err(HandlerError::new(
            "identity_log_enabling",
            "identity log bootstrap is in progress",
        ));
    }
    if request.method == "remove_root" {
        let root: entorhinal_core::RemoveRootRequest =
            serde_json::from_value(request.params.clone()).map_err(invalid_params)?;
        if store.root_count(&root.project_id).map_err(storage_error)? <= 1 {
            return Err(HandlerError::new(
                "identity_log_enabling",
                "last-root removal is fenced during bootstrap",
            ));
        }
    }
    Ok(())
}

pub(super) fn replan_folder_presence(
    store: &RegistryStore,
    machine: &str,
) -> Result<crate::hub_write::Replanned, HandlerError> {
    use crate::hub_write::Replanned;
    match store.folder_presence_changes(machine)? {
        Some(entry) => Ok(Replanned::Body(json!(entry))),
        None => Ok(Replanned::Refused(HandlerError::new(
            "folder_presence_unchanged",
            "folder presence is already current",
        ))),
    }
}

/// Internal fleet write. Keep an unsettled attempt's request key even if the
/// observed folders have since changed; settle it before planning the next diff.
pub(super) async fn write_folder_presence(
    log: &dyn crate::hub_identity_log::SharedLog,
    sql: &crate::hub_write::HubSql,
    machine: &str,
    pending: Option<entorhinal_core::hub_store::HubAttempt>,
    deadline: Instant,
) -> Result<bool, HandlerError> {
    use entorhinal_core::folder_presence::OP;
    let (key, digest, expected, body) = if let Some(attempt) = pending {
        (
            attempt.write.request_key,
            attempt.write.params_digest,
            attempt.write.expected,
            json!({"op":OP,"machine":machine}),
        )
    } else {
        log.catch_up(deadline).await?;
        let expected = log.applied(deadline).await?;
        let local = machine.to_owned();
        let Some(entry) = sql
            .run(deadline, "plan folder presence", move |store| {
                Ok(store.folder_presence_changes(&local)?)
            })
            .await?
        else {
            return Ok(false);
        };
        (
            crate::hub_write::new_op_id()?,
            crate::hub_write::params_digest(OP, &json!({"machine":machine}))?,
            expected,
            json!(entry),
        )
    };
    match log
        .append_folder_presence(&key, &digest, expected, body, deadline)
        .await
    {
        Ok(()) => Ok(true),
        Err(error) if error.code == "folder_presence_unchanged" => Ok(true),
        Err(error) => Err(error),
    }
}

/// Publish the computer name Callosum reports as this computer's member name.
/// The store decides again inside each preview whether the name is still news,
/// so an operator's rename that reaches the log first is not overwritten.
pub(super) async fn write_synced_member_name(
    log: &dyn crate::hub_identity_log::SharedLog,
    sql: &crate::hub_write::HubSql,
    name: String,
    now: i64,
    deadline: Instant,
) -> Result<super::member::SyncPass, HandlerError> {
    use super::member::{SyncPass, SET_NAME};
    use crate::hub_write::Replanned;
    const SEEN: &str = "member_name_already_seen";
    let digest =
        crate::hub_write::params_digest("member.sync_name", &json!({"callosum_name":name}))?;
    log.catch_up(deadline).await?;
    let expected = log.applied(deadline).await?;
    let preview = Arc::new(move |store: &RegistryStore, entry_id: &str| {
        let preview = preview_local(store, entry_id, None, None, now, || {
            Ok(store.sync_member_name(&name, "entorhinal")?)
        })?;
        Ok::<_, HandlerError>(match preview {
            HubPreview::Shared(body, local) => {
                HubPreview::Shared(body, Box::new(local.with_callosum_name(Some(name.clone()))))
            }
            local => local,
        })
    });
    let plan = preview.clone();
    let own_digest = digest.clone();
    let (pending, planned) = sql
        .run(deadline, "plan synced member name", move |store| {
            // An append whose outcome was unknown is settled under its own
            // request key instead of being sent a second time.
            let pending = store
                .open_hub_attempts(&format!("local:{SET_NAME}"))?
                .into_iter()
                .find(|attempt| attempt.write.params_digest == own_digest);
            let planned = plan(store, &crate::hub_write::new_op_id()?)?;
            Ok((pending, planned))
        })
        .await?;
    let HubPreview::Shared(body, local) = planned else {
        return Ok(SyncPass::Recorded);
    };
    let (key, expected, local) = match pending {
        Some(attempt) => (attempt.write.request_key, attempt.write.expected, None),
        None => (crate::hub_write::new_op_id()?, expected, Some(local)),
    };
    let replan = move |store: &RegistryStore, _: &Value, entry_id: &str| {
        Ok(match preview(store, entry_id) {
            Ok(HubPreview::Shared(body, local)) => Replanned::WithLocal(body, local),
            Ok(HubPreview::Local(_)) => Replanned::Refused(HandlerError::new(
                SEEN,
                "this computer's name was already taken into account",
            )),
            Err(error) => Replanned::Refused(error),
        })
    };
    let appended = log
        .append_local(
            &key,
            &digest,
            expected,
            body,
            local.as_deref(),
            Arc::new(replan),
            deadline,
        )
        .await;
    match appended.and_then(hub_reply) {
        Ok(_) => Ok(SyncPass::Published),
        Err(error) if error.code == SEEN => Ok(SyncPass::Unchanged),
        Err(error) => Err(error),
    }
}

/// Runs a served write's work on the local store on the blocking pool, so a
/// stalled disk or a busy SQLite writer holds a blocking thread and never a
/// runtime worker. The operations are counted, so draining can wait for them.
/// `None` is a handler that a unit test built by value; it runs work inline.
struct LocalSql(Option<Arc<crate::move_driver::SqlOperations>>);

impl LocalSql {
    async fn run<T: Send + 'static>(
        &self,
        deadline: Instant,
        operation: &'static str,
        work: impl FnOnce() -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let Some(operations) = &self.0 else {
            return work();
        };
        let expired = move || {
            HandlerError::new(
                "identity_log_contended",
                format!("{operation} deadline expired before it started"),
            )
        };
        let mut job = tokio::task::spawn_blocking(operations.tracked(move || {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            work()
        }));
        let finished = match timeout_at(deadline, &mut job).await {
            Ok(finished) => finished,
            Err(_) => {
                // This cancels only work that is still queued. A transaction
                // that has started can't be stopped, so wait for its outcome
                // instead of reporting a failure that may have committed.
                job.abort();
                match job.await {
                    Err(error) if error.is_cancelled() => return Err(expired()),
                    finished => finished,
                }
            }
        };
        finished.map_err(|error| HandlerError::new("storage_error", error.to_string()))?
    }
}

/// A served write that turned out to be local, with everything its commit needs.
struct LocalCommit {
    store: RegistryStore,
    state: String,
    request: WireRequest,
    key: RouteKey,
    principal: String,
    prepared: Option<Write>,
    approval: Option<Box<OperatorApproval>>,
    agent_write: bool,
    now: i64,
}

async fn hub_or_local_sql<R: Send + 'static>(
    local: &LocalSql,
    store: Option<&RegistryStore>,
    hub: &crate::hub_write::HubSql,
    deadline: Instant,
    operation: &'static str,
    work: impl FnOnce(&RegistryStore) -> Result<R, HandlerError> + Send + 'static,
) -> Result<R, HandlerError> {
    if let Some(store) = store {
        let store = store.clone();
        local.run(deadline, operation, move || work(&store)).await
    } else {
        hub.run(deadline, operation, work).await
    }
}

impl ProjectsHandler {
    pub(super) async fn probe_folder_access(
        &self,
        paths: impl IntoIterator<Item = String>,
        disconnected: &CancellationToken,
        deadline: Instant,
    ) -> Result<BTreeMap<String, String>, HandlerError> {
        let paths: BTreeSet<_> = paths.into_iter().filter(|path| !path.is_empty()).collect();
        let mut canonical_paths = BTreeMap::new();
        for path in paths {
            if disconnected.is_cancelled() {
                return Err(agent_ops::OperatorConfirmError::Declined.into());
            }
            if Instant::now() >= deadline {
                return Err(folder_access_pending());
            }
            let probe = self.folder_access_probe.clone();
            let input = PathBuf::from(&path);
            // The OS may pause this thread for permission. Only the wait is
            // cancellable once the syscall starts, so give the worker no store.
            let mut worker = tokio::task::spawn_blocking(move || probe(&input));
            let result = tokio::select! {
                biased;
                _ = disconnected.cancelled() => Err(agent_ops::OperatorConfirmError::Declined.into()),
                result = timeout_at(deadline, &mut worker) => match result {
                    Ok(result) => result.map_err(|error| HandlerError::new("storage_error", error.to_string())),
                    Err(_) => Err(folder_access_pending()),
                },
            };
            if result.is_err() {
                worker.abort();
            }
            let canonical = result?
                .and_then(|path| path.into_os_string().into_string().ok())
                .unwrap_or_else(|| path.clone());
            canonical_paths.insert(path, canonical);
        }
        Ok(canonical_paths)
    }

    async fn probe_write_folder_access(
        &self,
        write: &Write,
        paths: &[String],
        disconnected: &CancellationToken,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + FOLDER_ACCESS_BOUND;
        let probed = self
            .probe_folder_access(paths.iter().cloned(), disconnected, deadline)
            .await?;
        let stored = match write {
            Write::Folder(
                FolderWrite::Approve { project: true, .. } | FolderWrite::ApproveProjects(_),
                _,
            ) => {
                let paths = probed.values().cloned().collect::<Vec<_>>();
                self.served_hub_sql()
                    .run(
                        Instant::now() + DEADLINE,
                        "project_folder_access_paths",
                        move |store| Ok(store.project_roots_for_folder_access(&paths)?),
                    )
                    .await?
            }
            Write::WorkspaceRoot(
                write
                @ (WorkspaceRootWrite::Approve(_) | WorkspaceRootWrite::ApproveChecked { .. }),
                _,
            ) => {
                let write = write.clone();
                self.served_hub_sql()
                    .run(
                        Instant::now() + DEADLINE,
                        "workspace_folder_access_path",
                        move |store| Ok(write.folder_access_path(store)?.into_iter().collect()),
                    )
                    .await?
            }
            _ => return Ok(()),
        };
        self.probe_folder_access(
            stored.into_iter().filter(|path| {
                !probed.contains_key(path) && !probed.values().any(|canonical| canonical == path)
            }),
            disconnected,
            deadline,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn register_project_folder(
        &self,
        registration: entorhinal_core::project_folder::Registration,
        job_id: &str,
        principal: &str,
        sql: &Arc<crate::move_driver::SqlOperations>,
        retry_deadline: Option<Instant>,
    ) -> Result<String, HandlerError> {
        self.admit_store_write()?;
        let deadline = Instant::now() + DEADLINE;
        let deadline = retry_deadline.map_or(deadline, |end| end.min(deadline));
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "writer lock deadline expired")
            })?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        let now = (self.clock)();
        let request_key = crate::project_folder::registration_key(job_id);
        let path = registration.path.clone();
        let principal_owned = principal.to_owned();
        let (body, hub_work) = crate::catalog_sql::until(deadline, "register project folder", sql.tracked(move || {
            use entorhinal_core::{AddRootRequest, RegisterRequest};
            let label = Some(registration.label.clone());
            let (folder, params) = if let Some(project_id) = &registration.project_id {
                let add = AddRootRequest { label, project_id: project_id.clone(), root: path, actor: None };
                (FolderWrite::Add(add.clone()), json!({"projectId":add.project_id,"root":add.root,"label":add.label,"requestKey":request_key}))
            } else {
                let register = RegisterRequest { label, name: registration.label.clone(), workspace_id: Some(registration.destination.workspace_id.clone()), roots: vec![path], request_key: Some(request_key), ..Default::default() };
                let params = serde_json::to_value(&register).map_err(invalid_params)?;
                (FolderWrite::Register(register), params)
            };
            let request = WireRequest { method: folder.op().into(), params };
            let state = store.identity_log_status().map_err(storage_error)?.state;
            bootstrap_fence(&store, &state, &request)?;
            let plan = match folder.precheck_project_folder_job(&store, now, registration)? {
                FolderPrecheck::Cached(body) => return Ok((Some(body), None)),
                FolderPrecheck::Ready(plan) => plan,
            };
            if store.hub_log_base()?.is_some() {
                Ok((None, Some((request, Write::Folder(folder, Some(plan))))))
            } else {
                if Instant::now() >= deadline {
                    return Err(crate::catalog_sql::expired("register project folder"));
                }
                let body = folder.commit(&store.with_principal(&principal_owned), &plan, now)?;
                Ok((Some(body), None))
            }
        })).await?;
        drop(writer);
        let body = if let Some((request, write)) = hub_work {
            self.health.hub.require_not_seeding()?;
            if !self.residence().is_some_and(|residence| residence.ready()) {
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "hub snapshot and residence have not caught up",
                ));
            }
            self.hub_shared_write(&request, write, principal, None, None, deadline)
                .await?
        } else {
            body.expect("local folder write produced a reply")
        };
        self.commits.notify_waiters();
        let body = self.record_mutation(Ok(body))?;
        let value: Value = serde_json::from_slice(&body).map_err(invalid_params)?;
        value["result"]["projectId"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| {
                HandlerError::new(
                    "storage_error",
                    "project folder registration returned no project id",
                )
            })
    }

    /// Refuse a batch before its prompt when none of its entries could be written.
    pub(super) async fn check_batch_writable(&self, deadline: Instant) -> Result<(), HandlerError> {
        let hub = self
            .served_hub_sql()
            .run(deadline, "shared_backend", |store| {
                let request = WireRequest {
                    method: "register".into(),
                    params: Value::Null,
                };
                let state = store.identity_log_status()?.state;
                bootstrap_fence(store, &state, &request)?;
                Ok(store.hub_log_base()?.is_some())
            })
            .await?;
        if hub {
            self.require_hub_writable()?;
        }
        Ok(())
    }

    fn require_hub_writable(&self) -> Result<(), HandlerError> {
        self.require_unfenced()?;
        self.health.hub.require_not_seeding()?;
        if !self.residence().is_some_and(|residence| residence.ready()) {
            return Err(HandlerError::new(
                "hub_not_ready",
                "hub snapshot and residence have not caught up",
            ));
        }
        Ok(())
    }

    /// Write one entry of a confirmed batch as its own journal or shared write,
    /// with the checks of the single operation and without prompting again.
    pub(super) async fn commit_batch_entry(
        &self,
        entry: BatchEntry,
        principal: &str,
    ) -> Result<Vec<u8>, EntryFailure> {
        let deadline = Instant::now() + DEADLINE;
        let (request, write) = match entry {
            BatchEntry::Workspace(req, key) => (
                WireRequest {
                    method: "create_workspace".into(),
                    params: json!({"workspaceId":req.workspace_id,"name":req.name,"requestKey":key}),
                },
                Write::CreateWorkspace(req, key),
            ),
            BatchEntry::Project(req) => (
                WireRequest {
                    method: "register".into(),
                    params: json!(req),
                },
                Write::Folder(FolderWrite::Register(req), None),
            ),
        };
        let key = request.params["requestKey"]
            .as_str()
            .expect("batch entries have a request key")
            .to_owned();
        match Box::pin(self.write_batch_entry(request, write, principal, deadline)).await {
            Ok(body) => self
                .record_mutation(Ok(body))
                .map_err(EntryFailure::Interrupted),
            Err(error) if interrupts_batch(&error) => Err(EntryFailure::Interrupted(error)),
            // An earlier try of this entry may still be on its way to the hub.
            // Reporting a refusal then could contradict what the log records.
            Err(error) => match self.served_hub_sql().attempt(&key, deadline).await {
                Ok(None) => Err(EntryFailure::Refused(error)),
                Ok(Some(attempt)) if attempt.outcome.is_some() => Err(EntryFailure::Refused(error)),
                _ => Err(EntryFailure::Interrupted(error)),
            },
        }
    }

    async fn write_batch_entry(
        &self,
        request: WireRequest,
        write: Write,
        principal: &str,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_write()?;
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "writer lock deadline expired")
            })?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        let now = (self.clock)();
        let owner = principal.to_owned();
        let (request, outcome) = crate::catalog_sql::until(
            deadline,
            "write a batch entry",
            self.catalog_sql.tracked(move || {
                // The blocking job keeps the lock even if its caller times out.
                let _writer = writer;
                if let Some(fence) = store.fence() {
                    return Err(fence.refusal().into());
                }
                let state = store.identity_log_status()?.state;
                bootstrap_fence(&store, &state, &request)?;
                let hub = store.hub_log_base()?.is_some();
                if hub {
                    // An entry that already landed must answer from its saved
                    // reply; checking it again would find its own project.
                    let (key, digest) = hub_request(&request, &write)?;
                    let key = key.expect("batch entries have a request key");
                    if let Some(reply) = store.hub_local_reply(&key, &digest)? {
                        return Ok((request, ControlFlow::Break((hub_reply(reply)?, false))));
                    }
                }
                let write = match write {
                    Write::Folder(folder, _) => match folder.precheck(&store, now)? {
                        FolderPrecheck::Cached(body) => {
                            return Ok((request, ControlFlow::Break((body, false))));
                        }
                        FolderPrecheck::Ready(plan) => Write::Folder(folder, Some(plan)),
                    },
                    write => write,
                };
                if hub {
                    return Ok((request, ControlFlow::Continue(write)));
                }
                let before = store.generation()?;
                let body = write.run(&store, &owner, now, "", None, None)?;
                let committed = store.generation()? != before;
                Ok((request, ControlFlow::Break((body, committed))))
            }),
        )
        .await?;
        let (body, committed) = match outcome {
            ControlFlow::Break(done) => done,
            ControlFlow::Continue(write) => {
                self.require_hub_writable()?;
                let body = self
                    .hub_shared_write(&request, write, principal, None, None, deadline)
                    .await?;
                (body, true)
            }
        };
        if committed {
            self.commits.notify_waiters();
        }
        Ok(body)
    }

    // Keep pack resolution and preview construction out of the ordinary write poll frame.
    #[inline(never)]
    fn prepare_pack_confirmation<'a>(
        &'a self,
        req: &'a PackRequest,
        received: Instant,
    ) -> BoxFuture<'a, Result<PackConfirmation, HandlerError>> {
        Box::pin(async move {
            match self.precheck_pack(req.clone()).await? {
                PackPrecheck::Done(body) => Ok(ControlFlow::Break(body)),
                PackPrecheck::Ready(plan) => {
                    // Leave time for the prompt even if pack resolution used most of its budget.
                    let deadline = received + OPERATOR_BOUND - Duration::from_secs(10);
                    let plan = Box::pin(self.preview_pack_confirmation(*plan, deadline)).await?;
                    Ok(ControlFlow::Continue(Box::new(plan)))
                }
            }
        })
    }

    pub(super) async fn seed_domain_entry_wait(
        &self,
        req: entorhinal_core::SetProjectDomainRequest,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.write_wait_inner(
            WireRequest {
                method: "project.set_domain".into(),
                params: json!(req),
            },
            key,
            Instant::now(),
            Some(Write::SeedDomain(req)),
            None,
        )
        .await
    }

    pub(super) async fn avatar_manifest_entry_wait(
        &self,
        approval: Arc<agent_ops::AvatarBatchApproval>,
        index: usize,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.write_wait_inner(
            WireRequest {
                method: "agent.set_avatar".into(),
                params: Value::Null,
            },
            key,
            Instant::now(),
            Some(Write::ManifestAvatar(approval, index)),
            None,
        )
        .await
    }

    pub(super) async fn retirement_entry_wait(
        &self,
        approval: Arc<agent_ops::RetirementBatchApproval>,
        index: usize,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.write_wait_inner(
            WireRequest {
                method: "agent.dispose".into(),
                params: Value::Null,
            },
            key,
            Instant::now(),
            Some(Write::Retire(approval, index)),
            None,
        )
        .await
    }

    /// Append an ordinary retirement after restore has checked the confirmed plan
    /// and revalidated that this computer still holds the Fonso it created.
    #[allow(
        dead_code,
        reason = "joined restore is not dispatched until authorization is wired"
    )]
    pub(super) async fn retire_for_restore(
        &self,
        agent: &str,
        request_key: String,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.admit_store_write()?;
        self.require_unfenced()?;
        self.require_hub_writable()?;
        let method = "agent.dispose".to_owned();
        let params = json!({"agent_id":agent,"request_key":request_key});
        let request = WireRequest {
            method: method.clone(),
            params: params.clone(),
        };
        self.hub_shared_write(
            &request,
            Write::Agent(method, params),
            "direct",
            None,
            None,
            deadline,
        )
        .await?;
        self.commits.notify_waiters();
        Ok(())
    }

    pub(super) async fn consent_write_wait(
        &self,
        plan: entorhinal_core::agent::consent::ConsentWrite,
        commit: entorhinal_core::agent::consent::ConsentCommit,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.write_wait_inner(
            WireRequest {
                method: "agent.consent_write".into(),
                params: Value::Null,
            },
            (0, 0),
            Instant::now(),
            Some(Write::Consent(plan, Box::new(commit))),
            Some(deadline),
        )
        .await
    }

    #[inline(never)]
    pub(super) fn write_wait(
        &self,
        request: WireRequest,
        key: RouteKey,
        received: Instant,
    ) -> BoxFuture<'_, Result<Vec<u8>, HandlerError>> {
        // The shared writer's confirmation and archive work must not inflate
        // the serving future for unrelated management requests.
        Box::pin(self.write_wait_inner(request, key, received, None, None))
    }

    async fn write_wait_inner(
        &self,
        mut request: WireRequest,
        key: RouteKey,
        received: Instant,
        consent: Option<Write>,
        consent_deadline: Option<Instant>,
    ) -> Result<Vec<u8>, HandlerError> {
        let agent_write = consent.is_some();
        self.admit_store_method(&request.method)?;
        // Only the served async path can confirm writes. admit/execute remain
        // unconfirmed, including synchronous tests and non-confirmable methods.
        let admission = self.admission_for(key);
        let removal = super::project_remove::write(&request.method);
        if removal {
            super::project_remove::admit_write(&request.method, &admission)?;
        }
        let target = request.method == super::catalog_install_target::SET;
        let phone = target && super::catalog_install_target::admit_target_write(&admission)?;
        let paired_phone = admission
            .paired_peer()
            .is_some_and(|peer| peer.peer_class == subc_protocol::scope::FederatedPeerClass::Phone);
        let create_workspace = request.method == super::record_creation::WORKSPACE;
        if create_workspace {
            super::record_creation::admit_workspace(&admission)?;
        }
        let phone_register = paired_phone && request.method == "register";
        let phone_assign = paired_phone && request.method == super::record_creation::ASSIGN;
        let phone_project = paired_phone
            && (removal
                || phone_register
                || phone_assign
                || matches!(
                    request.method.as_str(),
                    "project.set_domain" | super::project_pack::SET | super::project_pack::CLEAR
                ));
        let folder_approval =
            super::paired_app::FOLDER_APPROVALS.contains(&request.method.as_str());
        let phone_folder = paired_phone && folder_approval;
        let paired_project = (folder_approval
            || removal
            || super::paired_app::PROJECT_WRITES.contains(&request.method.as_str()))
            && admission.paired_app_device().is_some();
        let direct = !agent_write
            && (removal
                || create_workspace
                || paired_project
                || phone_project
                || phone_folder
                || ((phone || matches!(admission.principal, Some(Principal::Direct)))
                    && (agent_ops::CONFIRMABLE_METHODS.contains(&request.method.as_str())
                        || request.method == super::user_profile::SET
                        || request.method == "placement.backfill"
                        || super::project_pack::CONFIRMED.contains(&request.method.as_str())
                        || request.method == super::catalog_install_target::SET
                        || super::requires_folder_confirmation(&request.method, &request.params))));
        if request.method == "placement.backfill" {
            authorize_write(&request.method, admission.principal.as_ref())?;
        }
        if request.method == super::user_profile::SET {
            super::user_profile::admit(admission.principal.as_ref(), admission.flow_id.as_deref())?;
        }
        refuse_flow_write(&request.method, admission.flow_id.as_deref())?;
        if folder_approval && (paired_project || phone_folder) && admission.claim_scope().is_some()
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "folder approvals require a paired device route without a Fonso or flow claim",
            ));
        }
        if phone_project && admission.claim_scope().is_some() {
            return Err(HandlerError::new(
                "caller_forbidden",
                "project settings cannot be changed from a claimed phone route",
            ));
        }
        if request.method == super::member::SET_NAME {
            super::member::admit(admission.principal.as_ref())?;
        }
        if !direct && !agent_write {
            authorize_write(&request.method, admission.principal.as_ref())?;
            admission.admit_unpaired_assignment(&request.method)?;
        }
        let (_creation_guard, creation_digest) =
            if paired_phone && (create_workspace || phone_register || phone_assign) {
                if let Some(replay) = self
                    .prepare_phone_creation(
                        &request.method,
                        &mut request.params,
                        received + OPERATOR_BOUND,
                    )
                    .await?
                {
                    if let Some(reply) = replay.reply {
                        return Ok(reply);
                    }
                    (Some(replay.guard), Some(replay.digest))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
        let precheck_started = if creation_digest.is_some() {
            Instant::now()
        } else {
            received
        };
        let principal = if matches!(&consent, Some(Write::SeedDomain(..))) {
            super::project_pack::admit_seed(super::project_kind::SEED, &admission)?;
            principal_label(admission.principal.as_ref())
        } else if agent_write {
            "agent".into()
        } else {
            principal_label(admission.principal.as_ref())
        };
        if request.method == super::project_pack::SET_DEFAULT {
            let req = serde_json::from_value(request.params).map_err(invalid_params)?;
            return Box::pin(self.commit_project_default(
                req,
                None,
                principal,
                received + DEADLINE,
            ))
            .await;
        }
        // Session registration is machine-local, but uses the same SQLite
        // writer connection as shared writes. Wait for its synchronous mutex
        // off the runtime. Do not join the shared-log writer queue: background
        // network reads hold that queue even without an open SQL transaction.
        // Resolve which modules may register sessions only after rejecting
        // writes on read-only flow routes, so refused callers do not query the
        // daemon. Pass those answers to admission; synchronous callers cannot
        // reuse the serving path's capability cache.
        if request.method == super::sessions::REGISTER_SESSION {
            let providers = self
                .route_session_providers(&request.method, &admission)
                .await;
            let (_, role) = self.admit_with(&request.method, key, Some(&providers))?;
            let role = role.ok_or_else(|| sessions::orchestrator_unbound(Some(&providers)))?;
            let store = self.with_store(|s| Ok(s.clone()))?;
            let now = (self.clock)();
            let clock = self.clock;
            let residence = self.residence();
            let hub_selected = self.hub_backend_selected();
            let liveness = self.liveness.clone();
            let worker = tokio::task::spawn_blocking(move || {
                // On a single-worker test runtime this panics before SQLite if
                // registration is ever moved from this blocking thread back onto
                // an async task: test builds call `block_in_place`, which panics
                // when called from an async task on that runtime but not from a
                // blocking thread.
                #[cfg(test)]
                tokio::task::block_in_place(|| {});
                crate::hub_residence::with_claim_context(
                    residence.as_deref(),
                    hub_selected,
                    |context| {
                        sessions::register_session_on_store(
                            &store,
                            request.params,
                            role,
                            now,
                            clock,
                            context,
                            &liveness,
                        )
                    },
                )
            });
            return timeout_at(received + DEADLINE, worker)
                .await
                .map_err(|_| {
                    HandlerError::new(
                        "identity_log_contended",
                        "session registration deadline expired",
                    )
                })?
                .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
        }
        // Ending a session is machine-local like registration and takes the
        // same path: admission against the orchestrator's provider, then the
        // SQL on the blocking pool through the store's fenced writer.
        if request.method == super::sessions::END_SESSION {
            let providers = self
                .route_session_providers(&request.method, &admission)
                .await;
            self.admit_with(&request.method, key, Some(&providers))?;
            let store = self.with_store(|s| Ok(s.clone()))?;
            let now = (self.clock)();
            let worker = tokio::task::spawn_blocking(move || {
                sessions::end_session_on_store(&store, request.params, now)
            });
            let deadline = received + DEADLINE;
            return timeout_at(deadline, worker)
                .await
                .map_err(|_| {
                    HandlerError::new("identity_log_contended", "session end deadline expired")
                })?
                .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
        }
        // Recording a session's network access is machine-local and admitted
        // like ending one. The handler's clock goes to the blocking thread
        // and is read inside the store's fenced transaction, so the entry is
        // stamped when it commits rather than when the request arrived.
        if request.method == super::sessions::SET_SESSION_NETWORK {
            let providers = self
                .route_session_providers(&request.method, &admission)
                .await;
            self.admit_with(&request.method, key, Some(&providers))?;
            let store = self.with_store(|s| Ok(s.clone()))?;
            let clock = self.clock;
            let worker = tokio::task::spawn_blocking(move || {
                sessions::set_session_network_on_store(&store, request.params, clock)
            });
            let deadline = received + DEADLINE;
            return timeout_at(deadline, worker)
                .await
                .map_err(|_| {
                    HandlerError::new("identity_log_contended", "session network deadline expired")
                })?
                .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
        }
        // Data references are machine-local too, but only the computer that
        // holds the Fonso may set them.
        if request.method == super::sessions::SET_DATA_REFS {
            let providers = self
                .route_session_providers(&request.method, &admission)
                .await;
            self.admit_with(&request.method, key, Some(&providers))?;
            let store = self.with_store(|s| Ok(s.clone()))?;
            let (residence, hub_selected) = (self.residence(), self.hub_backend_selected());
            let worker = tokio::task::spawn_blocking(move || {
                sessions::set_data_refs_on_store(
                    &store,
                    residence.as_deref(),
                    hub_selected,
                    request.params,
                )
            });
            let deadline = received + DEADLINE;
            return timeout_at(deadline, worker)
                .await
                .map_err(|_| {
                    HandlerError::new("identity_log_contended", "data references deadline expired")
                })?
                .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
        }
        let candidate = agent_write || shared_candidate(&request.method);
        let hub_sql = self.served_hub_sql();
        let local_sql = LocalSql(self.this.get().map(|_| self.served_reads.clone()));
        let mut early_deadline = precheck_started + DEADLINE;
        let read_backend = |store: &RegistryStore| Ok(store.hub_log_base()?.is_some());
        let hub = if !candidate {
            false
        } else if self.hub_switch.is_none() && !self.hub_backend_selected() {
            let store = self.with_store(|s| Ok(s.clone()))?;
            read_backend(&store)?
        } else {
            hub_sql
                .run(early_deadline, "shared_backend", read_backend)
                .await?
        };
        let mut store = if hub {
            None
        } else {
            Some(self.with_store(|s| Ok(s.clone()))?)
        };
        if hub && !self.residence().is_some_and(|residence| residence.ready()) {
            return Err(HandlerError::new(
                "hub_not_ready",
                "hub snapshot and residence have not caught up",
            ));
        }
        if request.method == super::member::SET_NAME {
            let params = request.params.clone();
            let name = hub_or_local_sql(
                &local_sql,
                store.as_ref(),
                &hub_sql,
                early_deadline,
                "prepare_member_name",
                move |store| super::member::prepare(store, params),
            )
            .await?;
            request.params = serde_json::to_value(name).expect("member name encodes");
        }
        let state = hub_or_local_sql(
            &local_sql,
            store.as_ref(),
            &hub_sql,
            early_deadline,
            "identity_log_status",
            |store| Ok(store.identity_log_status().map_err(storage_error)?.state),
        )
        .await?;
        let mut prepared = if agent_write {
            consent
        } else if create_workspace || phone_register {
            let creation = super::record_creation::decode(
                &request.method,
                request.params.clone(),
                paired_phone,
            )?;
            Some(Write::Creation(Box::new(creation), None, creation_digest))
        } else if phone_assign {
            let assign: WorkspaceAssignmentRequest =
                serde_json::from_value(request.params.clone()).map_err(invalid_params)?;
            Some(Write::Assign(
                assign.with_phone_digest(creation_digest.expect("phone assignment has a key"))?,
                None,
            ))
        } else if removal {
            let removal = super::project_remove::decode(&request.method, request.params.clone())?;
            let computers = self.removal_computers(removal.owners.is_some(), &admission);
            Some(Write::ConfirmedRemove(Box::new((removal, computers))))
        } else {
            (candidate || direct)
                .then(|| Write::decode(&request.method, request.params.clone()))
                .transpose()?
        };
        if agent_write && matches!(state.as_str(), "enabling" | "joining") {
            return Err(HandlerError::new(
                "identity_log_enabling",
                "identity log bootstrap is in progress",
            ));
        }
        if let (true, Some(Write::Member(_, callosum_name))) = (hub, &mut prepared) {
            // Saved with the rename, so the background sync keeps the
            // operator's name until Callosum reports a different one. Only a
            // hub write holds no store handle across this read.
            *callosum_name =
                super::hub_membership::peers::account_name(self.callosum_identity.as_ref()).await;
        }
        if matches!(state.as_str(), "enabling" | "joining") {
            let req = WireRequest {
                method: request.method.clone(),
                params: request.params.clone(),
            };
            let state = state.clone();
            hub_or_local_sql(
                &local_sql,
                store.as_ref(),
                &hub_sql,
                early_deadline,
                "bootstrap_fence",
                move |store| bootstrap_fence(store, &state, &req),
            )
            .await?;
        }
        if hub
            && request.method == agent_ops::SET_GITHUB_IDENTITY
            && principal == "reserved:claustrum"
        {
            entorhinal_core::agent::check_vault_github_write(request.params.clone())?;
        }
        if hub && request.method != "agent.create" {
            if let Some(write) = &prepared {
                let (key, digest) = hub_request(&request, write)?;
                if let Some(key) = key {
                    if let Some(reply) = hub_sql
                        .run(early_deadline, "hub_local_reply", move |store| {
                            Ok(store.hub_local_reply(&key, &digest)?)
                        })
                        .await?
                    {
                        let reply = hub_reply(reply)?;
                        return if request.method.starts_with("agent.") {
                            self.attach_incarnation(reply)
                        } else {
                            Ok(reply)
                        };
                    }
                    if let Write::InstallTarget(install) = write {
                        let lookup = install.change.request_key.clone();
                        let saved = hub_sql
                            .run(early_deadline, "hub_install_continuation", move |store| {
                                Ok(store.hub_install_continuation(&lookup)?)
                            })
                            .await?;
                        if let Some(saved) = saved.filter(|saved| saved.install_replan.is_some()) {
                            if self.legacy_review_retired
                                && saved
                                    .install_approval()
                                    .is_some_and(|approval| approval.review.is_some())
                            {
                                return Err(HandlerError::new(
                                    "review_required",
                                    "prepare a v2 install review with catalog.review_prepare",
                                ));
                            }
                            let (key, digest) = hub_request(&request, write)?;
                            let log =
                                self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                                    HandlerError::new(
                                        "hub_not_ready",
                                        "hub identity writer is not installed",
                                    )
                                })?;
                            let body = Box::pin(self.hub_install_target(
                                log,
                                super::catalog_install_target::HubInstall {
                                    key: key.as_deref().expect("target request has a key"),
                                    digest: &digest,
                                    principal: &principal,
                                    change: install.change.clone(),
                                    approval: None,
                                    saved: Some(saved),
                                },
                                early_deadline,
                            ))
                            .await?;
                            self.commits.notify_waiters();
                            return self.record_mutation(Ok(body));
                        }
                    }
                }
            }
        }
        let hub_create = if request.method == "agent.create" && hub {
            let residence = self.residence().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub residence watch is not installed")
            })?;
            let write = prepared.clone().expect("create is a shared write");
            let caller = principal.clone();
            hub_sql
                .run(early_deadline, "probe_agent_create", move |store| {
                    write.probe(store, "agent.create", &caller)
                })
                .await?;
            let key = request.params["request_key"]
                .as_str()
                .filter(|key| !key.is_empty())
                .ok_or_else(|| {
                    HandlerError::new("request_key_required", "request_key is required")
                })?;
            let digest = crate::hub_write::params_digest(&request.method, &request.params)?;
            // A retried create with no `install` resumes its saved hub write.
            // A hire carries `install` again on every retry: if another
            // computer appended first and the saved entry must be replaced,
            // the exact persona version is checked again before the new send.
            if request.params.get("install").is_none()
                && hub_sql.attempt(key, early_deadline).await?.is_some()
            {
                return self.attach_incarnation(
                    Box::pin(residence.create(key, &digest, None, received + DEADLINE)).await?,
                );
            }
            Some((residence, key.to_owned(), digest))
        } else {
            None
        };
        let mut confirmation = None;
        let mut approval = None;
        let mut budget_start = precheck_started;
        let mut install_review = None;
        use entorhinal_core::catalog_install_target::{
            InstallApprovalSource, InstallApprovalWrite,
        };
        let mut install_source = InstallApprovalSource::ComputerPrompt;
        let _install_review_lease =
            if let (true, Some(Write::InstallTarget(write))) = (direct, prepared.as_ref()) {
                write
                    .change
                    .approve
                    .as_ref()
                    .map(|_| self.take_install_review_lease(&write.change).map(Box::new))
                    .transpose()?
            } else {
                None
            };
        if direct {
            let assignment_computer = phone_assign.then(|| self.paired_prompt_target());
            if let Some((write, paths)) = prepared
                .as_ref()
                .and_then(|write| write.folder_access_paths().map(|paths| (write, paths)))
            {
                // Permission can take longer than SQLite's budget, but must
                // not keep a store open or shorten the following precheck.
                drop(store.take());
                self.probe_write_folder_access(write, paths, &admission.disconnected)
                    .await?;
                budget_start = Instant::now();
                early_deadline = budget_start + DEADLINE;
                if !hub {
                    store = Some(self.with_store(|store| Ok(store.clone()))?);
                }
            }
            if hub
                && matches!(&prepared, Some(Write::ConfirmedRemove(removal)) if removal.0.owners.is_some())
            {
                let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                    HandlerError::new("hub_not_ready", "hub identity writer is not installed")
                })?;
                log.catch_up(early_deadline).await?;
            }
            let (precheck, confirmed_write) = if let Some(Write::Pack(req, _)) = prepared.as_ref() {
                // The catalog verifier reacquires a store only for each tracked SQL step.
                drop(store.take());
                match self.prepare_pack_confirmation(req, received).await? {
                    ControlFlow::Break(body) => (AgentPrecheck::Cached(body), None),
                    ControlFlow::Continue(plan) => (
                        AgentPrecheck::Ready(plan.summary().to_owned()),
                        Some(Write::Pack(req.clone(), Some(plan))),
                    ),
                }
            } else if let Some(Write::InstallTarget(write)) = prepared.as_ref() {
                drop(store.take());
                let change = write.change.clone();
                match timeout_at(
                    early_deadline,
                    Box::pin(self.precheck_install_target(change.clone(), hub)),
                )
                .await
                .map_err(|_| super::catalog_sql::expired("prepare computer install target"))??
                {
                    super::catalog_install_target::Precheck::Reply(body) => {
                        (AgentPrecheck::Cached(body), None)
                    }
                    super::catalog_install_target::Precheck::Prompt(proposal, review) => {
                        if phone {
                            install_source = InstallApprovalSource::FedPhone;
                        } else if proposal.allows_desktop_press(&change) {
                            install_source = InstallApprovalSource::DesktopSkipped;
                        }
                        install_review = review;
                        (
                            AgentPrecheck::Ready(proposal.summary.clone()),
                            Some(Write::InstallTarget(Box::new(InstallTargetWrite {
                                change,
                                proposal: Some(proposal),
                                membership: Some(
                                    self.install_work().membership(early_deadline).await,
                                ),
                            }))),
                        )
                    }
                }
            } else {
                let check = prepared.clone();
                let method = request.method.clone();
                let params = request.params.clone();
                let clock = self.clock;
                let computer =
                    (create_workspace || phone_register).then(|| self.paired_prompt_target());
                let assign_computer = assignment_computer.clone();
                let summary_suffix = if phone_folder {
                    admission
                        .paired_peer()
                        .map(|peer| self.paired_prompt_suffix(Some(peer.peer_name.as_str())))
                } else {
                    paired_project.then(|| self.paired_prompt_suffix(admission.paired_app_device()))
                };
                hub_or_local_sql(
                    &local_sql,
                    store.as_ref(),
                    &hub_sql,
                    early_deadline,
                    "precheck_operator_confirmation",
                    move |store| {
                        if let Some(Write::Creation(creation, _, digest)) = check.as_ref() {
                            let (precheck, workspace) = super::record_creation::precheck(
                                creation,
                                store,
                                computer.as_deref().expect("creation names the computer"),
                                digest.as_deref(),
                            )?;
                            return Ok((
                                precheck,
                                Some(Write::Creation(creation.clone(), workspace, digest.clone())),
                            ));
                        }
                        if let Some(Write::Folder(write, _)) = &check {
                            return Ok(
                                match write.precheck_with_suffix(
                                    store,
                                    clock(),
                                    summary_suffix.as_deref().unwrap_or(""),
                                )? {
                                    FolderPrecheck::Cached(body) => {
                                        (AgentPrecheck::Cached(body), None)
                                    }
                                    FolderPrecheck::Ready(plan) => (
                                        plan.summary().map_or(AgentPrecheck::NoPrompt, |summary| {
                                            AgentPrecheck::Ready(summary.to_owned())
                                        }),
                                        Some(Write::Folder(write.clone(), Some(plan))),
                                    ),
                                },
                            );
                        }
                        if let Some(Write::WorkspaceRoot(write, _)) = &check {
                            let precheck = if let Some(suffix) = &summary_suffix {
                                write.precheck_with_suffix(store, suffix)?
                            } else {
                                write.precheck(store)?
                            };
                            return Ok(match precheck {
                                WorkspaceRootPrecheck::Cached(body) => {
                                    (AgentPrecheck::Cached(body), None)
                                }
                                WorkspaceRootPrecheck::Ready(plan) => (
                                    AgentPrecheck::Ready(plan.summary().to_owned()),
                                    Some(Write::WorkspaceRoot(write.clone(), Some(plan))),
                                ),
                            });
                        }
                        if let Some(Write::Assign(write, _)) = check
                            .as_ref()
                            .filter(|_| summary_suffix.is_some() || assign_computer.is_some())
                        {
                            return Ok(
                                match write.precheck(
                                    store,
                                    clock(),
                                    summary_suffix.as_deref().unwrap_or(""),
                                )? {
                                    WorkspaceAssignmentPrecheck::Cached(body) => {
                                        (AgentPrecheck::Cached(body), None)
                                    }
                                    WorkspaceAssignmentPrecheck::Ready(plan) => {
                                        let summary = if let Some(computer) = &assign_computer {
                                            let (name, workspace) =
                                                plan.named_destination().expect(
                                                    "phone placement names an existing workspace",
                                                );
                                            super::record_creation::assignment_question(
                                                name, workspace, computer,
                                            )
                                            .summary()
                                        } else {
                                            plan.summary().to_owned()
                                        };
                                        (
                                            AgentPrecheck::Ready(summary),
                                            Some(Write::Assign(write.clone(), Some(plan))),
                                        )
                                    }
                                },
                            );
                        }
                        let precheck = if let Some(Write::PlacementBackfill(req)) = &check {
                            if let Some(body) = store.shared_request_cache(
                                "placement.backfill",
                                req.request_key.as_deref(),
                            )? {
                                AgentPrecheck::Cached(body)
                            } else {
                                AgentPrecheck::Ready(store.placement_backfill_precheck()?)
                            }
                        } else if let Some(Write::User(req)) = &check {
                            store.precheck_user_confirmation(req)?
                        } else if let Some(Write::ConfirmedRemove(removal)) = &check {
                            if removal.0.owners.is_some()
                                && !hub
                                && store.identity_log_status()?.state == "enabled"
                            {
                                if let Some(reply) = store.confirmed_removal_cache(&removal.0)? {
                                    return Ok((AgentPrecheck::Cached(reply), None));
                                }
                                return Err(HandlerError::new(
                                    "peer_build_too_old",
                                    "shared removal receipts require the hub identity log",
                                ));
                            }
                            removal.0.precheck(
                                store,
                                &removal.1,
                                summary_suffix.as_deref().unwrap_or(""),
                            )?
                        } else {
                            store.precheck_agent_confirmation(&method, params, clock())?
                        };
                        Ok((precheck, None))
                    },
                )
                .await?
            };
            // A placement approval carries a digest of the planned move. Box
            // the approval so the writer holds only a pointer across awaits.
            let checked_approval = match precheck {
                AgentPrecheck::Cached(body) => {
                    return if request.method.starts_with("agent.") {
                        self.attach_incarnation(body)
                    } else {
                        Ok(body)
                    }
                }
                AgentPrecheck::Ready(summary) => Some(OperatorApproval::new(summary)),
                AgentPrecheck::Placement(plan) => Some(OperatorApproval::for_placement(plan)),
                AgentPrecheck::Avatar {
                    summary,
                    agent_generation,
                } => Some(OperatorApproval::for_avatar(summary, agent_generation)),
                AgentPrecheck::Domain {
                    summary,
                    prior_domain,
                } => Some(OperatorApproval::for_domain(summary, prior_domain)),
                // A confirmable method whose precheck found nothing needing approval.
                AgentPrecheck::NoPrompt => None,
            }
            .map(Box::new);
            prepared = confirmed_write.or(prepared);
            if let Some(checked) = checked_approval {
                // The prompt keeps the checked plan, not a lease on SQLite.
                drop(store.take());
                let owner_removal = matches!(&prepared, Some(Write::ConfirmedRemove(removal)) if removal.0.owners.is_some());
                if hub && (paired_project || owner_removal || phone_register) {
                    self.health.hub.require_not_seeding()?;
                    let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                        HandlerError::new("hub_not_ready", "hub identity writer is not installed")
                    })?;
                    let required = match &prepared {
                        Some(Write::Folder(_, Some(plan))) if plan.writes_rootless_project() => {
                            Some(entorhinal_core::PROJECT_ROOTLESS_OP)
                        }
                        _ if phone_register => Some(entorhinal_core::PROJECT_ROOTLESS_OP),
                        Some(Write::Assign(_, Some(plan))) if plan.removes_placement() => {
                            Some(entorhinal_core::UNPLACE_PROJECT_OP)
                        }
                        _ if owner_removal => {
                            Some(entorhinal_core::project_removal_receipt::SHARED_OP)
                        }
                        _ => None,
                    };
                    if let Some(op) = required {
                        log.require_capability_for_write(op, early_deadline).await?;
                    }
                }
                #[cfg(test)]
                if let Some(barrier) = &self.confirmation_admission_barrier {
                    barrier.wait().await;
                }
                let mut guard = agent_ops::ConfirmationGuard::take(&self.confirmation_slot, key)?;
                // Removal precedes signalling in on_route_gone. A closure between
                // admission and slot installation is therefore never lost.
                if !self.route_admissions().contains_key(&key) {
                    return Err(agent_ops::OperatorConfirmError::Declined.into());
                }
                // The SDK waits up to 290 seconds. Our receipt-relative 270-second
                // bound expires first and drops its future, withdrawing the prompt.
                // Checked approvals and paired folder approvals require a
                // prompt, not a named operation the daemon could skip.
                let phone_words = match &prepared {
                    Some(Write::Creation(creation, existing, _)) if paired_phone => {
                        let question = super::record_creation::question(
                            creation,
                            existing.as_deref(),
                            &self.paired_prompt_target(),
                        );
                        (question.summary() == checked.summary()).then(|| question.words())
                    }
                    Some(Write::Assign(_, Some(plan))) if phone_assign => {
                        let (name, workspace) = plan
                            .named_destination()
                            .expect("phone placement names an existing workspace");
                        let computer = assignment_computer
                            .as_deref()
                            .expect("phone placement names the computer");
                        Some(
                            super::record_creation::assignment_question(name, workspace, computer)
                                .words(),
                        )
                    }
                    _ => None,
                };
                let confirm = if !paired_project
                    && !phone_folder
                    && !phone_register
                    && !phone_assign
                    && !create_workspace
                    && !ALWAYS_PROMPT_FOLDER_WRITES.contains(&request.method.as_str())
                    && (phone_project
                        || matches!(
                            install_source,
                            InstallApprovalSource::FedPhone | InstallApprovalSource::DesktopSkipped
                        )
                        || ROUTINE_CONFIRM_OPERATIONS.contains(&request.method.as_str())
                        || requires_folder_confirmation(&request.method, &request.params))
                {
                    self.operator_confirmer.confirm_operation(
                        checked.summary(),
                        key,
                        &request.method,
                    )
                } else {
                    self.operator_confirmer
                        .ask_operator(checked.summary(), phone_words, key)
                };
                tokio::select! {
                    biased;
                    _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
                    result = timeout_at(received + OPERATOR_BOUND, confirm) => {
                        result.map_err(|_| HandlerError::from(agent_ops::OperatorConfirmError::Declined))??;
                    }
                }
                if Instant::now() >= received + OPERATOR_BOUND {
                    return Err(agent_ops::OperatorConfirmError::Declined.into());
                }
                budget_start = Instant::now();
                approval = Some(checked);
                confirmation = Some(guard);
            }
        } else if state == "enabled" {
            if let Some(write) = &prepared {
                let write = write.clone();
                let method = request.method.clone();
                let caller = principal.clone();
                if let Some(body) = hub_or_local_sql(
                    &local_sql,
                    store.as_ref(),
                    &hub_sql,
                    early_deadline,
                    "probe_shared_write",
                    move |store| write.probe(store, &method, &caller),
                )
                .await?
                {
                    return if request.method.starts_with("agent.") {
                        self.attach_incarnation(body)
                    } else {
                        Ok(body)
                    };
                }
            }
        }
        let deadline = if let Some(deadline) = consent_deadline {
            deadline
        } else if direct {
            (budget_start + DEADLINE).min(received + OPERATOR_BOUND)
        } else {
            received + DEADLINE
        };
        let install_digest = if let Some(Write::InstallTarget(write)) = prepared.as_ref() {
            let approved = write
                .proposal
                .as_ref()
                .expect("computer install requires a proposal");
            let stale = || {
                HandlerError::new(
                    "operator_approval_stale",
                    "computer install proposal changed during confirmation",
                )
            };
            let work = self.install_work();
            let recheck = timeout_at(
                deadline,
                Box::pin(work.propose(
                    write.change.clone(),
                    approved.now,
                    approved.connect_ref(),
                    deadline,
                    crate::catalog_install_target::ReviewUse::App,
                )),
            );
            let guard = confirmation
                .as_mut()
                .expect("computer install requires a prompt");
            let mut latest = tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
                result = recheck => result.map_err(|_| super::catalog_sql::expired("revalidate computer install target"))?.map_err(|_| stale())?,
            };
            latest.omit_connection_needs();
            latest
                .approved_connect_refs
                .clone_from(&approved.approved_connect_refs);
            if latest != **approved {
                return Err(stale());
            }
            let serializes = latest.serializes_review();
            Some((
                latest
                    .selection
                    .digest()
                    .map_err(entorhinal_core::RegistryError::from)?,
                latest.third_party,
                serializes,
            ))
        } else {
            None
        };
        let install_review_commit = if install_review.is_some() {
            Some(
                timeout_at(deadline, self.install_review_commit.clone().lock_owned())
                    .await
                    .map_err(|_| super::catalog_sql::expired("commit computer install review"))?,
            )
        } else {
            None
        };
        if install_digest
            .as_ref()
            .is_some_and(|(_, _, serializes)| *serializes)
            && self
                .install_work()
                .db(|store| Ok(store.catalog_pending_install_card()?.is_some()))
                .await?
        {
            return super::catalog_install_target::pending_review_reply(true);
        }
        if let Some((residence, request_key, digest)) = hub_create {
            let agent_id = (self.agent_id_draw)()?;
            let avatar = if request.params.get("avatar").is_none_or(Value::is_null) {
                Some((self.agent_avatar_draw)()?)
            } else {
                None
            };
            let now = (self.clock)();
            let write = prepared.expect("create is a shared write");
            let preview = move |store: &RegistryStore, saved: Option<&Value>| {
                let saved = saved.and_then(super::hub_residence::create_after_image);
                let id = saved
                    .and_then(|body| body["agent_id"].as_str())
                    .unwrap_or(&agent_id);
                let time = saved
                    .and_then(|body| body["row"]["updated_at_ms"].as_i64())
                    .unwrap_or(now);
                preview_hub_create(store, || {
                    write.clone().run(
                        store,
                        &principal,
                        time,
                        id,
                        avatar.clone(),
                        approval.as_deref(),
                    )
                })
            };
            let create = Box::pin(residence.create(
                &request_key,
                &digest,
                Some(Arc::new(preview)),
                deadline,
            ));
            let reply = if let Some(guard) = &mut confirmation {
                tokio::select! {
                    biased;
                    _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
                    result = create => result,
                }
            } else {
                create.await
            }?;
            return self.record_mutation(self.attach_incarnation(reply));
        }
        let lock = timeout_at(deadline, self.writer.clone().lock_owned());
        let lock_result = if let Some(guard) = &mut confirmation {
            tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
                result = lock => result,
            }
        } else {
            lock.await
        };
        let writer = lock_result.map_err(|_| {
            HandlerError::new("identity_log_contended", "writer lock deadline expired")
        })?;
        if super::rest_ops::needs_active_computer(&request.method) {
            self.require_unfenced()?;
        }
        if !hub && store.is_none() {
            store = Some(self.with_store(|s| Ok(s.clone()))?);
        }
        // Re-read after the lock: enable/join can change state while we queue.
        let (state, hub) = hub_or_local_sql(
            &local_sql,
            store.as_ref(),
            &hub_sql,
            deadline,
            "shared_backend",
            move |store| {
                Ok((
                    store.identity_log_status().map_err(storage_error)?.state,
                    candidate && store.hub_log_base()?.is_some(),
                ))
            },
        )
        .await?;
        let install_review = if let Some(review) = install_review {
            let now = (self.clock)();
            review.check_expiry(now)?;
            Some((review, now))
        } else {
            None
        };
        if hub {
            drop(store);
            drop(writer);
            self.health.hub.require_not_seeding()?;
            if !self.residence().is_some_and(|residence| residence.ready()) {
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "hub snapshot and residence have not caught up",
                ));
            }
            let write = prepared.expect("shared write was decoded");
            // Keep the hub-only future out of the local write state machine.
            let install = install_digest.map(|(_, packages, _)| {
                Box::new(match &install_review {
                    Some((review, _)) => review.local_write(packages, install_source),
                    None => InstallApprovalWrite {
                        tool_request: None,
                        source: install_source,
                        packages,
                        review: None,
                    },
                })
            });
            let result = Box::pin(
                self.hub_shared_write(&request, write, &principal, approval, install, deadline),
            );
            let body = if let Some(guard) = &mut confirmation {
                tokio::select! {
                    biased;
                    _ = guard.cancelled.wait_for(|closed| *closed) => return Err(agent_ops::OperatorConfirmError::Declined.into()),
                    result = result => result,
                }
            } else {
                result.await
            }?;
            drop(install_review_commit);
            self.commits.notify_waiters();
            return self.record_mutation(if request.method.starts_with("agent.") {
                self.attach_incarnation(body)
            } else {
                Ok(body)
            });
        }
        let store = store.ok_or_else(|| {
            self.health
                .store_refusal
                .get()
                .unwrap_or_else(crate::hub_write::store_unavailable)
        })?;
        if agent_write && matches!(state.as_str(), "enabling" | "joining") {
            return Err(HandlerError::new(
                "identity_log_enabling",
                "identity log bootstrap is in progress",
            ));
        }
        if install_digest.is_some() {
            bootstrap_fence(&store, &state, &request)?;
            let mut confirmation = confirmation.expect("catalog write requires a prompt");
            if *confirmation.cancelled.borrow_and_update() {
                return Err(agent_ops::OperatorConfirmError::Declined.into());
            }
            let write = prepared.expect("catalog write was prepared");
            let now = (self.clock)();
            let health = self.health.clone();
            let body = super::catalog_sql::until(
                deadline,
                "commit catalog pin change",
                self.catalog_sql.tracked(move || {
                    let (_writer, _confirmation, _commit) =
                        (writer, confirmation, install_review_commit);
                    let body = write.run(&store, &principal, now, "", None, approval.as_deref())?;
                    if let Some((digest, packages, _)) = install_digest {
                        if let Some((review, reviewed_at)) = install_review {
                            let local = review.local_write(packages, install_source);
                            review.record(&store, &digest, local, &body, reviewed_at)?;
                        } else {
                            let local = InstallApprovalWrite {
                                tool_request: None,
                                source: install_source,
                                packages,
                                review: None,
                            };
                            store.catalog_record_local_install_approval(
                                &local,
                                &digest,
                                &serde_json::from_slice(&body).map_err(invalid_params)?,
                                now,
                            )?;
                        }
                    }
                    health.catalog.refresh_default_install_failures(&store);
                    Ok(body)
                }),
            )
            .await?;
            self.commits.notify_waiters();
            return self.record_mutation(Ok(body));
        }
        let commit = LocalCommit {
            store,
            state,
            request,
            key,
            principal,
            prepared,
            approval,
            agent_write,
            now: (self.clock)(),
        };
        let Some(handler) = self.this.get().and_then(std::sync::Weak::upgrade) else {
            return self.commit_local(commit);
        };
        // The job owns the guards, and it publishes its own commit. If this
        // caller leaves, no other write can start before the job ends, and
        // readers still hear about it.
        local_sql
            .run(deadline, "commit local write", move || {
                let _writer = writer;
                if confirmation
                    .as_ref()
                    .is_some_and(|guard| *guard.cancelled.borrow())
                {
                    return Err(agent_ops::OperatorConfirmError::Declined.into());
                }
                handler.commit_local(commit)
            })
            .await
    }

    /// The last checks, the journal commit and the wake-ups of a local write.
    /// The caller holds the writer lock.
    fn commit_local(&self, commit: LocalCommit) -> Result<Vec<u8>, HandlerError> {
        let LocalCommit {
            store,
            state,
            request,
            key,
            principal,
            prepared,
            approval,
            agent_write,
            now,
        } = commit;
        bootstrap_fence(&store, &state, &request)?;
        let creating = request.method == "agent.create";
        if creating {
            if let Some(body) =
                prepared
                    .as_ref()
                    .unwrap()
                    .probe(&store, &request.method, &principal)?
            {
                return if request.method.starts_with("agent.") {
                    self.attach_incarnation(body)
                } else {
                    Ok(body)
                };
            }
        }
        let agent_id = if creating {
            (self.agent_id_draw)()?
        } else {
            String::new()
        };
        let avatar = if creating && request.params.get("avatar").is_none_or(Value::is_null) {
            Some((self.agent_avatar_draw)()?)
        } else {
            None
        };
        if agent_write {
            let body = prepared
                .unwrap()
                .run(&store, &principal, now, &agent_id, avatar, None)?;
            self.commits.notify_waiters();
            return self.record_mutation(Ok(body));
        }
        if approval.is_some() || creating || matches!(&prepared, Some(Write::Folder(_, Some(_)))) {
            let before = store.generation().map_err(storage_error)?;
            let body = prepared.unwrap().run(
                &store,
                &principal,
                now,
                &agent_id,
                avatar,
                approval.as_deref(),
            )?;
            // Prepared local commits wake the identity feed just like
            // execute does; a cached reply must not wake idle readers.
            let committed = store.generation().map_err(storage_error)? != before;
            if committed {
                self.commits.notify_waiters();
            }
            return self.record_mutation(if request.method.starts_with("agent.") {
                self.attach_incarnation(body)
            } else {
                Ok(body)
            });
        }
        self.execute(request, key)
    }

    pub(super) async fn write_catalog_auto_updates(
        &self,
        req: entorhinal_core::catalog_auto_updates::SetRequest,
        computer: String,
        principal: &str,
        expected_hub: bool,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        use entorhinal_core::catalog_auto_updates::SET_OP;
        let writer = timeout_at(deadline, self.writer.lock())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "writer lock deadline expired")
            })?;
        let sql = self.served_hub_sql();
        let check = req.clone();
        let hub = sql
            .run(deadline, SET_OP, move |store| {
                let hub = store.hub_log_base()?.is_some();
                let setting = store.catalog_auto_updates()?;
                check.check_fleet(&setting)?;
                if hub != expected_hub {
                    return Err(HandlerError {
                        code: "setting_changed".into(),
                        message: "the registry changed while confirming automatic updates".into(),
                        detail: Some(json!(setting)),
                    });
                }
                Ok(hub)
            })
            .await?;
        let body = if hub {
            drop(writer);
            self.health.hub.require_not_seeding()?;
            self.hub_shared_write(
                &WireRequest {
                    method: SET_OP.into(),
                    params: json!(req),
                },
                Write::AutoUpdates(req, computer),
                principal,
                None,
                None,
                deadline,
            )
            .await?
        } else {
            let principal = principal.to_owned();
            let now = (self.clock)();
            let body = sql
                .run(deadline, SET_OP, move |store| {
                    if store.identity_log_status()?.state != "disabled" {
                        return Err(HandlerError::new(
                            "hub_not_ready",
                            "the shared registry is not ready",
                        ));
                    }
                    Ok(store
                        .with_principal(&principal)
                        .set_catalog_auto_updates(&req, &computer, now)?)
                })
                .await?;
            drop(writer);
            body
        };
        self.commits.notify_waiters();
        self.record_mutation(Ok(body))
    }

    pub(super) fn auto_updates_hub_request(
        req: &entorhinal_core::catalog_auto_updates::SetRequest,
    ) -> Result<(String, String), HandlerError> {
        let (key, digest) = hub_request(
            &WireRequest {
                method: entorhinal_core::catalog_auto_updates::SET_OP.into(),
                params: json!(req),
            },
            &Write::AutoUpdates(req.clone(), String::new()),
        )?;
        Ok((
            key.expect("setting writes always have a request key"),
            digest,
        ))
    }

    pub(super) async fn write_head_adoption(
        &self,
        adoption: Arc<super::head_handover::Adoption>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let request = WireRequest {
            method: entorhinal_core::agent::SET_SUPERVISOR_OP.into(),
            params: json!({"request_key":adoption.request_key}),
        };
        match self
            .hub_shared_write(
                &request,
                Write::AdoptOrphans(adoption),
                super::head_handover::PRINCIPAL,
                None,
                None,
                deadline,
            )
            .await
        {
            Ok(reply) => {
                self.record_mutation(Ok(reply))?;
                Ok(())
            }
            Err(error) if error.code == "head_moved" => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn hub_shared_write(
        &self,
        request: &WireRequest,
        write: Write,
        principal: &str,
        approval: Option<Box<OperatorApproval>>,
        install: Option<Box<entorhinal_core::catalog_install_target::InstallApprovalWrite>>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.require_unfenced()?;
        let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
            HandlerError::new("hub_not_ready", "hub identity writer is not installed")
        })?;
        let (key, digest) = hub_request(request, &write)?;
        let key = key.map_or_else(crate::hub_write::new_op_id, Ok)?;
        if let Write::InstallTarget(write) = write {
            return Box::pin(self.hub_install_target(
                log,
                super::catalog_install_target::HubInstall {
                    key: &key,
                    digest: &digest,
                    principal,
                    change: write.change,
                    approval: write.proposal.map(|proposal| (*proposal, install)),
                    saved: None,
                },
                deadline,
            ))
            .await;
        }
        let sql = self.served_hub_sql();
        let lookup = key.clone();
        let proof = digest.clone();
        let (reply, saved_time) = sql
            .run(deadline, "hub_local_reply", move |store| {
                let reply = store.hub_local_reply(&lookup, &proof)?;
                let time = if reply.is_none() {
                    store.hub_local_time(&lookup)?
                } else {
                    None
                };
                Ok((reply, time))
            })
            .await?;
        if let Some(reply) = reply {
            return hub_reply(reply);
        }
        let resume_capability = match &write {
            Write::ConfirmedRemove(removal) if removal.0.owners.is_some() => {
                Some(entorhinal_core::project_removal_receipt::SHARED_OP)
            }
            Write::AutoUpdates(..) => Some(entorhinal_core::catalog_auto_updates::SET_OP),
            _ => None,
        };
        let now = saved_time.unwrap_or_else(self.clock);
        let principal = principal.to_owned();
        let head_adoption = matches!(write, Write::AdoptOrphans(_));
        let preview = Arc::new(
            move |store: &RegistryStore, _: Option<&Value>, entry_id: &str| {
                let consent = match &write {
                    Write::Consent(_, consent) => Some(consent.as_ref()),
                    _ => None,
                };
                let label = if let Write::Folder(req, _) = &write {
                    req.label()
                } else {
                    None
                };
                let mut preview = preview_local(store, entry_id, consent, label, now, || {
                    write
                        .clone()
                        .run(store, &principal, now, "", None, approval.as_deref())
                })?;
                if approval.is_some()
                    && matches!(&write, Write::Agent(op, _) if op == entorhinal_core::agent::retirement::DISPOSE)
                {
                    if let HubPreview::Shared(_, local) = &mut preview {
                        local.report_mail_retirement = true;
                    }
                }
                write.keep_local_intent(preview)
            },
        );
        let attempt = sql.attempt(&key, deadline).await?;
        let (expected, body, continuation) = if let Some(attempt) = attempt {
            // A saved attempt only exposes its header here, so check that
            // every computer can read receipts before resuming the attempt.
            if let Some(capability) = resume_capability {
                log.require_capability_for_write(capability, deadline)
                    .await?;
            }
            let record = crate::fleet_record::UnverifiedRecord::parse(
                &attempt.write.key,
                &attempt.write.value,
            )?;
            (
                attempt.write.expected,
                json!({"op":record.header().kind}),
                None,
            )
        } else {
            log.catch_up(deadline).await?;
            let expected = log.applied(deadline).await?;
            let preview = preview.clone();
            match sql
                .run(deadline, "preview_hub_write", move |store| {
                    preview(store, None, &crate::hub_write::new_op_id()?)
                })
                .await?
            {
                HubPreview::Local(reply) => return Ok(reply),
                HubPreview::Shared(body, local) => (expected, body, Some(local)),
            }
        };
        let replan = move |store: &RegistryStore, saved: &Value, entry_id: &str| match preview(
            store,
            Some(saved),
            entry_id,
        ) {
            Ok(HubPreview::Shared(body, local)) => {
                Ok(crate::hub_write::Replanned::WithLocal(body, local))
            }
            Ok(HubPreview::Local(_)) => Ok(crate::hub_write::Replanned::Refused(
                HandlerError::new("head_moved", "operation no longer needs a shared entry"),
            )),
            Err(error) if head_adoption && super::head_handover::retryable(&error) => Err(error),
            Err(error) => Ok(crate::hub_write::Replanned::Refused(error)),
        };
        hub_reply(
            log.append_local(
                &key,
                &digest,
                expected,
                body,
                continuation.as_deref(),
                Arc::new(replan),
                deadline,
            )
            .await?,
        )
    }
}

fn hub_request(
    request: &WireRequest,
    write: &Write,
) -> Result<(Option<String>, String), HandlerError> {
    if let Write::ManifestAvatar(approval, index) = write {
        let (key, digest) = approval.entry_hub_request(*index).ok_or_else(|| {
            HandlerError::new("invalid_request", "manifest entry has no request key")
        })?;
        return Ok((Some(key.to_owned()), digest.to_owned()));
    }
    if let Write::Retire(approval, index) = write {
        let (key, digest) = approval.plan.entry_hub_request(*index).ok_or_else(|| {
            HandlerError::new("invalid_request", "retirement entry has no request key")
        })?;
        return Ok((Some(key.to_owned()), digest.to_owned()));
    }
    let consent = match write {
        Write::Consent(_, commit) => Some(commit.as_ref()),
        _ => None,
    };
    let key = if let Some(commit) = consent {
        let identity = &commit.request.identity;
        Some(format!(
            "consent:{}:{}:{}",
            identity.agent_id, identity.tool, identity.request_key
        ))
    } else if let Write::AutoUpdates(req, _) = write {
        Some(req.write_key())
    } else {
        request.params["request_key"]
            .as_str()
            .or_else(|| request.params["requestKey"].as_str())
            .map(str::to_owned)
    };
    let mut edited;
    let params =
        if matches!(write, Write::InstallTarget(_)) && request.params.get("approve").is_some() {
            // The confirmation is local; the same edit names the shared write
            // regardless of the proof or selections offered on this computer.
            edited = request.params.clone();
            edited
                .as_object_mut()
                .expect("decoded install edit")
                .remove("approve");
            &edited
        } else {
            &request.params
        };
    let digest = crate::hub_write::params_digest(
        &request.method,
        &json!([params, consent.map(|c| &c.request.args_digest)]),
    )?;
    Ok((key, digest))
}

pub(super) enum HubPreview {
    Local(Vec<u8>),
    Shared(Value, Box<entorhinal_core::HubContinuation>),
}

pub(super) struct MailWrite {
    pub mutation: entorhinal_core::mail_assignments::MailMutation,
    pub reply: Value,
    pub receipt: Option<entorhinal_core::mail_assignments::MailCommitReceipt>,
    pub history: Vec<entorhinal_core::mail_assignments::history::Report>,
    pub expected_mail_generation: Option<i64>,
}

pub(super) type MailPlan =
    Arc<dyn Fn(&RegistryStore) -> Result<MailWrite, HandlerError> + Send + Sync>;

impl ProjectsHandler {
    pub(super) async fn write_mail_mutation(
        &self,
        key: String,
        digest: String,
        principal: String,
        plan: MailPlan,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_write()?;
        let sql = self.served_hub_sql();
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "writer lock deadline expired")
            })?;
        let local = sql
            .run(deadline, "mail_write_mode", |store| {
                Ok(store.identity_log_status()?.state == "disabled")
            })
            .await?;
        let now = (self.clock)();
        let body = if local && !self.hub_backend_selected() {
            let commits = self.commits.clone();
            sql.run(deadline, "mail_write_local", move |store| {
                // Keep the writer guard until the SQL job actually finishes,
                // even if the request times out while the job is running.
                let _writer = writer;
                let write = plan(store)?;
                let body = encode_result(write.reply)?;
                store
                    .with_principal(&principal)
                    .apply_reviewed_mail_mutation(
                        write.mutation,
                        "entorhinal",
                        write.receipt.as_ref(),
                        write.expected_mail_generation,
                        &write.history,
                    )?;
                commits.notify_waiters();
                Ok(body)
            })
            .await?
        } else {
            drop(writer);
            self.health.hub.require_not_seeding()?;
            let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub identity writer is not installed")
            })?;
            let preview = Arc::new(move |store: &RegistryStore, entry_id: &str| {
                let write = plan(store)?;
                let mut preview = preview_local(store, entry_id, None, None, now, || {
                    Ok(store
                        .with_principal(&principal)
                        .apply_reviewed_mail_mutation(
                            write.mutation,
                            "entorhinal",
                            None,
                            write.expected_mail_generation,
                            &[],
                        )?)
                })?;
                if let HubPreview::Shared(_, local) = &mut preview {
                    local.reply = json!({"result":write.reply});
                    local.mail_receipt = write.receipt;
                    local.mail_history = write.history;
                }
                Ok::<_, HandlerError>(preview)
            });
            let (expected, body, continuation) = if let Some(attempt) =
                sql.attempt(&key, deadline).await?
            {
                let saved = crate::fleet_record::UnverifiedRecord::parse(
                    &attempt.write.key,
                    &attempt.write.value,
                )?;
                (
                    attempt.write.expected,
                    json!({"op":saved.header().kind}),
                    None,
                )
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                let plan = preview.clone();
                match sql
                    .run(deadline, "preview_mail_write", move |store| {
                        plan(store, &crate::hub_write::new_op_id()?)
                    })
                    .await?
                {
                    HubPreview::Shared(body, continuation) => (expected, body, Some(continuation)),
                    HubPreview::Local(_) => {
                        return Err(HandlerError::new(
                            "hub_not_ready",
                            "mail write did not produce a shared entry",
                        ))
                    }
                }
            };
            let replan = move |store: &RegistryStore, _: &Value, entry: &str| {
                Ok(match preview(store, entry) {
                    Ok(HubPreview::Shared(body, local)) => {
                        crate::hub_write::Replanned::WithLocal(body, local)
                    }
                    Ok(HubPreview::Local(_)) => {
                        crate::hub_write::Replanned::Refused(HandlerError::new(
                            "hub_not_ready",
                            "mail write did not produce a shared entry",
                        ))
                    }
                    Err(error) => crate::hub_write::Replanned::Refused(error),
                })
            };
            hub_reply(
                log.append_local(
                    &key,
                    &digest,
                    expected,
                    body,
                    continuation.as_deref(),
                    Arc::new(replan),
                    deadline,
                )
                .await?,
            )?
        };
        self.commits.notify_waiters();
        self.record_mutation(Ok(body))
    }
}

pub(super) fn preview_local(
    store: &RegistryStore,
    entry_id: &str,
    consent: Option<&entorhinal_core::agent::consent::ConsentCommit>,
    label: Option<&str>,
    now: i64,
    apply: impl FnOnce() -> Result<Vec<u8>, HandlerError>,
) -> Result<HubPreview, HandlerError> {
    let captured = Arc::new(std::sync::Mutex::new(None));
    let slot = captured.clone();
    let result = store.preview_hub_write_with_local(
        entry_id.to_owned(),
        move |body, reply, approvals, generation| {
            *slot.lock().unwrap() = Some((body, reply, approvals, generation));
        },
        apply,
    );
    let preview = captured.lock().unwrap().take();
    match (preview, result) {
        (Some((bytes, reply, approvals, generation)), Err(_)) => {
            let body: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
            let result = &reply["result"];
            let roots = result["projectId"].as_str().and_then(|id| {
                let paths = |field: &str| {
                    result[field]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect::<Vec<_>>()
                };
                let mut roots = paths("roots");
                if let Some(root) = result["root"].as_str() {
                    roots.push(root.to_owned());
                }
                let parents = paths("derivedRootParents");
                (!roots.is_empty() || !parents.is_empty()).then(|| entorhinal_core::HubRoots {
                    project: id.into(),
                    roots,
                    parents,
                })
            });
            let mut continuation = entorhinal_core::HubContinuation::prepare_with_approvals(
                store,
                entry_id,
                now,
                reply,
                roots,
                label,
                consent.cloned().map(Into::into),
                approvals,
            )?
            .with_catalog_generation(generation);
            if body["op"] == entorhinal_core::catalog_install_target::SET_OP {
                let selection: entorhinal_core::catalog_install_target::InstallSelection =
                    serde_json::from_value(body["selection"].clone()).map_err(invalid_params)?;
                continuation.catalog_install_pins = selection.closure;
            }
            Ok(HubPreview::Shared(body, Box::new(continuation)))
        }
        (None, Err(error)) => Err(error),
        (None, Ok(reply)) => Ok(HubPreview::Local(reply)),
        (Some(_), Ok(_)) => Err(HandlerError::new(
            "storage_error",
            "hub preview unexpectedly committed",
        )),
    }
}

pub(super) fn hub_reply(bytes: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
    let value: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
    if let Some(error) = value.get("error") {
        let mut failure = HandlerError::new(
            error["code"].as_str().unwrap_or("storage_error"),
            error["message"]
                .as_str()
                .unwrap_or("local continuation refused"),
        );
        // A stale automatic-updates write returns the current switch value.
        // Other shared operations replay only the stored code and message.
        if failure.code == "setting_changed" {
            failure.detail = error
                .get("detail")
                .filter(|detail| !detail.is_null())
                .cloned();
        }
        return Err(failure);
    }
    Ok(bytes)
}

#[cfg(test)]
#[test]
fn catalog_auto_updates_hub_reply_preserves_setting_changed_detail() {
    let current = json!({"on":true,"log_position":7});
    let reply =
        json!({"error":{"code":"setting_changed","message":"switch changed","detail":current}});
    let error = hub_reply(reply.to_string().into_bytes()).unwrap_err();
    assert_eq!(error.code, "setting_changed");
    assert_eq!(error.detail, Some(current));
}

fn preview_hub_create(
    store: &RegistryStore,
    apply: impl FnOnce() -> Result<Vec<u8>, HandlerError>,
) -> Result<Value, HandlerError> {
    let captured = Arc::new(std::sync::Mutex::new(None));
    let slot = captured.clone();
    let status = store.identity_log_status()?;
    if status.state != "enabled" {
        return Err(HandlerError::new(
            "hub_not_ready",
            "hub identity log is not enabled",
        ));
    }
    let result = store.preview_hub_write(
        crate::hub_write::new_op_id()?,
        move |bytes, _| *slot.lock().unwrap() = Some(bytes),
        apply,
    );
    match result {
        Err(error) if error.code == "hub_write_preview" => {
            let bytes = captured.lock().unwrap().take().ok_or_else(|| {
                HandlerError::new("storage_error", "create preview has no after-image")
            })?;
            serde_json::from_slice(&bytes).map_err(invalid_params)
        }
        Err(error) => Err(error),
        Ok(_) => Err(HandlerError::new(
            "hub_not_ready",
            "Fonso create did not produce a shared after-image",
        )),
    }
}
