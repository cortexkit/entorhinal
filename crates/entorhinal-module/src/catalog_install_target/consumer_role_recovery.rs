use super::*;
use crate::catalog_install_target::{InstallWorkerEvent, INSTALL_STATUS, INSTALL_WORKER_EVENTS};
use crate::sessions::{ProviderResolver, SubcProviderResolver};
use std::path::Path;

struct CatalogWithFakeRoute {
    catalog: catalog_consumer::SubcConsumers,
    consumer: Arc<FakeConsumer>,
}

#[async_trait]
impl ConsumerDiscovery for CatalogWithFakeRoute {
    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        self.catalog.catalog_list().await
    }

    async fn installed_catalog(&self) -> Result<CatalogList, TransportError> {
        self.catalog.installed_catalog().await
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, "basal");
        Ok(self.consumer.clone())
    }
}

async fn wait_for_status(f: &Fixture, matches: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let wake = f.tools.handler.commits.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
            if matches(&status) {
                break status;
            }
            wake.await;
        }
    })
    .await
    .expect("install status did not change")
}

fn catalog_reads(daemon: &FakeDaemon) -> usize {
    daemon
        .calls()
        .iter()
        .filter(|call| matches!(call, DaemonCall::CatalogList))
        .count()
}

#[tokio::test(start_paused = true)]
async fn catalog_target_missing_consumer_role_background_waits_for_catalog_watch() {
    // Socket readiness is independent of virtual time. A blocked task prevents
    // Tokio from auto-advancing through I/O deadlines while the sockets are idle.
    let (clock_guard, hold_clock) = tokio::sync::oneshot::channel();
    let clock_task = tokio::task::spawn_blocking(|| hold_clock.blocking_recv());

    let mut f = Fixture::flow().await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(f.install_package(FLOW_NAME).await)["state"],
        "installed"
    );

    // Keep the worker's second verification in flight until the test releases
    // it. Advancing by a retry period while here can expire even healthy I/O.
    let url = f.registry.url.clone();
    f.tools.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let limits = Limits {
            json_timeout: Duration::from_secs(10),
            ..Limits::MODULE
        };
        let mut trust = crate::catalog_trust::CatalogTrust::with_client(
            store,
            scope,
            RegistryClient::loopback(&url, std::slice::from_ref(&url), limits),
        )?;
        trust.clock = clock;
        Ok(trust)
    });
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let keys_path = "/v1/registry/keys";
    let keys = f.registry.replies.lock().unwrap()[keys_path].clone();
    f.registry.serve(
        keys_path,
        Reply {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            ..keys.clone()
        },
    );
    release.notify_one(); // The first pass does not wait for the test.

    let daemon = FakeDaemon::new(consumer_snapshot(1, vec![]));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-target-role-recovery");
    let path = scratch.path().join("subc.json");
    let _wire = WireDaemon::start(daemon.clone(), &path).await;
    let args = ["--subc".into(), path.into_os_string()];
    let resolver = Arc::new(SubcProviderResolver::from_args(args.clone()));
    let _watch = resolver.catalog_changes();
    f.tools.handler.provider_resolver = resolver.clone();
    let consumer = f.consumers.consumer.clone();
    consumer.calls.lock().unwrap().clear();
    f.tools.handler.catalog_agent.consumers = Arc::new(CatalogWithFakeRoute {
        catalog: catalog_consumer::SubcConsumers(Arc::new(
            crate::log_client::SubcConnector::from_args(args),
        )),
        consumer: consumer.clone(),
    });
    while !resolver.cache_health().watch_live {
        tokio::task::yield_now().await;
    }

    let (observed, mut events) = tokio::sync::mpsc::unbounded_channel();
    INSTALL_WORKER_EVENTS.sync_scope(observed, || f.tools.handler.start_catalog_install_target());
    let missing_role = || InstallWorkerEvent::Waiting {
        error: Some("consumer_unavailable".into()),
        missing_role: true,
    };
    entered.notified().await;
    assert_eq!(events.recv().await, Some(missing_role()));
    let held = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(held["pending_error"]["code"], "consumer_unavailable");
    assert_eq!(held["ready"], json!([]));
    assert_eq!(held["active"], Value::Null);
    // Recording the refusal wakes one more pass. A catalog read does not mean
    // the pass has finished: the registry reply is still held here. The flow
    // requires a capability token, so a pass also reads the running modules'
    // tokens before consumer discovery refuses it: the first pass made two
    // reads and this one has made its first.
    entered.notified().await;
    assert_eq!(catalog_reads(&daemon), 3);
    f.registry.serve(keys_path, keys);
    release.notify_one();
    assert_eq!(events.recv().await, Some(missing_role()));

    tokio::time::advance(Duration::from_secs(16)).await;
    assert_eq!(
        events.recv().await,
        Some(InstallWorkerEvent::PeriodicTick { suppressed: true }),
        "background retried the unchanged catalog"
    );
    assert_eq!(catalog_reads(&daemon), 4);
    assert!(consumer.calls.lock().unwrap().is_empty());

    daemon.restart(consumer_snapshot(2, vec![consumer_role()]));
    daemon.catalog_notice(Some(2));
    assert_eq!(
        events.recv().await,
        Some(InstallWorkerEvent::Waiting {
            error: None,
            missing_role: false,
        })
    );
    let ready = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(ready["ready"][0]["state"], "ready");
    assert!(ready.get("pending_error").is_none());
    f.tools.handler.stop_catalog_install_target().await;
    resolver.stop().await;
    clock_guard.send(()).unwrap();
    clock_task.await.unwrap().unwrap();
    assert_eq!(
        consumer
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["catalog_consumer.check", "catalog_consumer.prefetch"],
    );
}

fn consumer_without_declarations(state: &str) -> DaemonSnapshot {
    consumer_in_state(state, false, None)
}

/// A `basal` catalog row in `state`, optionally listing its flow declarations
/// and the `enabled` value from the daemon's settings file.
fn consumer_in_state(
    state: &str,
    declared: bool,
    configured_enabled: Option<bool>,
) -> DaemonSnapshot {
    let mut entry = json!({
        "module_id":"basal","state":state,"ready":false,"roles":[],"control_ops":[]
    });
    if declared {
        entry["roles"] = json!([consumer_role()]);
        entry["capabilities"] = json!({"provides":[catalog_consumer::FLOW],"requires":[]});
    }
    if let Some(enabled) = configured_enabled {
        entry["configured_enabled"] = json!(enabled);
    }
    DaemonSnapshot::new(1, vec![], vec![entry])
}

async fn install_flow_with_daemon(f: &mut Fixture, daemon: &FakeDaemon, path: &Path) -> WireDaemon {
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(f.install_package(FLOW_NAME).await)["state"],
        "installed"
    );
    let wire = WireDaemon::start(daemon.clone(), path).await;
    let connector =
        crate::log_client::SubcConnector::from_args(["--subc".into(), path.as_os_str().to_owned()]);
    let consumer = f.consumers.consumer.clone();
    consumer.calls.lock().unwrap().clear();
    f.tools.handler.catalog_agent.consumers = Arc::new(CatalogWithFakeRoute {
        catalog: catalog_consumer::SubcConsumers(Arc::new(connector)),
        consumer,
    });
    wire
}

/// Most commits have nothing to do with installed packages, and every pass asks
/// the daemon for its whole catalog.
#[tokio::test]
async fn catalog_target_stays_idle_on_commits_that_change_no_install_input() {
    let mut f = Fixture::flow().await;
    let daemon = FakeDaemon::new(consumer_snapshot(1, vec![consumer_role()]));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-target-idle");
    let _wire = install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;
    f.tools.handler.provider_resolver = Arc::new(daemon.clone());
    let (observed, mut events) = tokio::sync::mpsc::unbounded_channel();
    INSTALL_WORKER_EVENTS.sync_scope(observed, || f.tools.handler.start_catalog_install_target());
    let idle = || InstallWorkerEvent::Waiting {
        error: None,
        missing_role: false,
    };
    // Preparing the generation wakes one more pass, which finds nothing to do.
    assert_eq!(events.recv().await, Some(idle()));
    assert_eq!(events.recv().await, Some(idle()));
    let reads = catalog_reads(&daemon);

    for _ in 0..3 {
        f.store()
            .apply_entry("fixture.unrelated", "{}", "test", None, |_| Ok(()))
            .unwrap();
        f.tools.handler.commits.notify_waiters();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(events.try_recv().is_err(), "an unrelated commit ran a pass");
    assert_eq!(catalog_reads(&daemon), reads);

    daemon.catalog_notice(Some(2));
    assert_eq!(events.recv().await, Some(idle()));
    assert!(catalog_reads(&daemon) > reads);
    f.tools.handler.stop_catalog_install_target().await;
}

#[tokio::test]
async fn catalog_target_restarting_without_declarations_holds_until_catalog_change() {
    let mut f = Fixture::flow().await;
    let daemon = FakeDaemon::new(consumer_without_declarations("restarting"));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-target-restarting");
    let _wire = install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;
    f.tools.handler.provider_resolver = Arc::new(daemon.clone());

    f.tools.handler.start_catalog_install_target();
    let held = wait_for_status(&f, |status| {
        !status["pending_error"].is_null()
            || !status["active"].is_null()
            || !status["ready"][0].is_null()
    })
    .await;
    assert_eq!(held["active"], Value::Null, "{held}");
    assert_eq!(held["ready"], json!([]), "{held}");
    assert_eq!(held["pending_error"]["code"], "consumer_unavailable");
    assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());

    daemon.restart(consumer_snapshot(2, vec![consumer_role()]));
    daemon.catalog_notice(Some(2));
    let status = wait_for_status(&f, |status| {
        status["ready"][0]["state"] == "ready" && status["pending_error"].is_null()
    })
    .await;
    f.tools.handler.stop_catalog_install_target().await;
    assert_eq!(status["ready"][0]["skipped"], json!([]));
    let generation = result(
        f.op(crate::tests::reserved("basal"), GENERATION, json!({}))
            .await,
    );
    assert_eq!(generation["ready"][0]["closure"][0]["name"], FLOW_NAME);
}

/// `catalog.installed` carries the install worker's failure with the same code
/// as `catalog.install_status`, naming the module that caused it, and drops it
/// once a build succeeds.
#[tokio::test]
async fn catalog_installed_reports_the_install_failure_until_a_build_succeeds() {
    let mut f = Fixture::flow().await;
    let daemon = FakeDaemon::new(consumer_without_declarations("restarting"));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-installed-pending-error");
    let _wire = install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;
    f.tools.handler.provider_resolver = Arc::new(daemon.clone());
    let installed = crate::catalog_installed::METHOD;

    f.tools.handler.start_catalog_install_target();
    let held = wait_for_status(&f, |status| !status["pending_error"].is_null()).await;
    assert_eq!(
        held["pending_error"],
        json!({"code":"consumer_unavailable","module_id":"basal"})
    );
    let inventory = result(f.op(Principal::Direct, installed, json!({})).await);
    assert_eq!(
        inventory["pending_error"],
        json!({"code":"consumer_unavailable","module_id":"basal"}),
        "{inventory}"
    );

    daemon.restart(consumer_snapshot(2, vec![consumer_role()]));
    daemon.catalog_notice(Some(2));
    wait_for_status(&f, |status| {
        status["ready"][0]["state"] == "ready" && status["pending_error"].is_null()
    })
    .await;
    f.tools.handler.stop_catalog_install_target().await;
    let inventory = result(f.op(Principal::Direct, installed, json!({})).await);
    assert!(inventory.get("pending_error").is_none(), "{inventory}");
}

/// Only a module turned off in the daemon's settings counts as missing: its
/// packages are skipped, whether or not its row lists declarations.
#[tokio::test]
async fn catalog_target_turned_off_consumer_skips_its_packages() {
    for declared in [false, true] {
        let mut f = Fixture::flow().await;
        let daemon = FakeDaemon::new(consumer_in_state("disabled", declared, Some(false)));
        let scratch = cortexkit_test_support::ScratchDir::new(&format!(
            "catalog-target-turned-off-{declared}"
        ));
        let _wire =
            install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;

        assert!(f
            .tools
            .handler
            .install_work()
            .reconcile(|| Ok("without-basal".into()), 100)
            .await
            .unwrap());
        let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
        assert_eq!(
            status["active"]["skipped"],
            json!([{"name":FLOW_NAME,"version":"1.0.0","reason":"no_consumer"}]),
            "declared: {declared}"
        );
        assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
    }
}

/// The daemon also reports `disabled` for a module stopped for an in-place
/// update. Unless its settings say it is turned off, the install target must
/// wait for it rather than build a generation without its packages.
#[tokio::test]
async fn catalog_target_disabled_consumer_not_turned_off_holds() {
    for declared in [false, true] {
        for configured_enabled in [None, Some(true)] {
            let case = format!("declared: {declared}, configured_enabled: {configured_enabled:?}");
            let mut f = Fixture::flow().await;
            let daemon =
                FakeDaemon::new(consumer_in_state("disabled", declared, configured_enabled));
            let scratch = cortexkit_test_support::ScratchDir::new(&format!(
                "catalog-target-disabled-{declared}-{configured_enabled:?}"
            ));
            let _wire =
                install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;

            let held = f
                .tools
                .handler
                .install_work()
                .reconcile(|| Ok("without-basal".into()), 100)
                .await
                .expect_err(&case);
            assert_eq!(held.code, "consumer_unavailable", "{case}");
            assert_eq!(held.detail.unwrap()["module_id"], "basal", "{case}");
            assert!(
                f.store().catalog_install_generations().unwrap().is_empty(),
                "{case}"
            );
            assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
        }
    }
}
