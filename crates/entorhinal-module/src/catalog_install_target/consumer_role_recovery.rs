use super::*;
use crate::catalog_install_target::INSTALL_STATUS;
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

async fn wait_for_catalog_reads(daemon: &FakeDaemon, expected: usize) {
    while daemon
        .calls()
        .iter()
        .filter(|call| matches!(call, DaemonCall::CatalogList))
        .count()
        < expected
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn catalog_target_missing_consumer_role_background_waits_for_catalog_watch() {
    let mut f = Fixture::flow().await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(f.install_package(FLOW_NAME).await)["state"],
        "installed"
    );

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
    tokio::time::timeout(Duration::from_secs(5), async {
        while !resolver.cache_health().watch_live {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("catalog watch did not start");

    f.tools.handler.start_catalog_install_target();
    let held = wait_for_status(&f, |status| {
        status["pending_error"]["code"] == "consumer_unavailable"
    })
    .await;
    assert_eq!(held["ready"], json!([]));
    assert_eq!(held["active"], Value::Null);
    // Recording the error wakes the worker once more. Wait for that pass
    // before crossing the next periodic retry without a catalog change.
    tokio::time::timeout(Duration::from_secs(5), wait_for_catalog_reads(&daemon, 2))
        .await
        .expect("background did not observe its status commit");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(16)).await;
    tokio::time::resume();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), wait_for_catalog_reads(&daemon, 3))
            .await
            .is_err(),
        "background retried the unchanged catalog"
    );
    assert!(consumer.calls.lock().unwrap().is_empty());

    daemon.restart(consumer_snapshot(2, vec![consumer_role()]));
    daemon.catalog_notice(Some(2));
    wait_for_status(&f, |status| {
        status["ready"][0]["state"] == "ready" && status.get("pending_error").is_none()
    })
    .await;
    f.tools.handler.stop_catalog_install_target().await;
    resolver.stop().await;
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
    DaemonSnapshot::new(
        1,
        vec![],
        vec![json!({
            "module_id":"basal","state":state,"ready":false,"roles":[],"control_ops":[]
        })],
    )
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

#[tokio::test]
async fn catalog_target_disabled_without_declarations_still_skips() {
    let mut f = Fixture::flow().await;
    let daemon = FakeDaemon::new(consumer_without_declarations("disabled"));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-target-disabled");
    let _wire = install_flow_with_daemon(&mut f, &daemon, &scratch.path().join("subc.json")).await;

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
        json!([{"name":FLOW_NAME,"version":"1.0.0","reason":"no_consumer"}])
    );
    assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
}
