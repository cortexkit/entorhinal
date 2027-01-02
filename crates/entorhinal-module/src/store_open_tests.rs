use super::*;

const DIRECT: RouteKey = (51, 1);
const OTHER: RouteKey = (52, 1);
const CODE: &str = "legacy_sharing_unsupported";

async fn damaged_request(handler: &ProjectsHandler, method: &str, params: Value) -> HandlerOutcome {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    handler.handle_served_request(&body, DIRECT).await
}

fn assert_damaged(outcome: HandlerOutcome) {
    let HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = outcome
    else {
        panic!("expected a permanent damaged-store refusal: {outcome:?}");
    };
    assert_eq!(code, "store_damaged");
    assert_eq!(message, "Fonsos and Projects' store failed its integrity check. Leave the folder as it is and send a report with `ck doctor --issue`.");
    assert_eq!(detail["retryable"], false);
    assert_eq!(detail["causes"][0]["code"], "database_damaged");
}

async fn check_damaged_state(handler: &ProjectsHandler) {
    let report = handler.health().await;
    assert_eq!(report.status, HealthStatus::Failing);
    assert_eq!(report.detail.as_deref(), Some("store_damaged"));
    assert_eq!(report.summary.as_deref(), Some("Fonsos and Projects' store failed its integrity check. Leave the folder as it is and send a report with `ck doctor --issue`."));
    let metrics = report.metrics.unwrap();
    assert_eq!(metrics["storeReady"], true);
    assert_eq!(metrics["causes"][0]["code"], "database_damaged");
    assert!(handler.startup_refusal().is_none());

    assert_damaged(damaged_request(handler, "enumerate", json!({})).await);
    assert_damaged(damaged_request(handler, "register", json!({})).await);
    assert!(matches!(
        damaged_request(handler, "fleet.epoch_current", json!({})).await,
        HandlerOutcome::Response(_)
    ));
    let HandlerOutcome::Response(body) = damaged_request(handler, "restore.here", json!({})).await
    else {
        panic!("restore inventory must still answer");
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"result":{"here_now":[{"what":"unreadable"}]}})
    );
}

#[tokio::test]
async fn damaged_store_still_serves_after_hello_and_keeps_the_file() {
    let (dir, descriptor) = tests::scratch_descriptor("damaged-store-on-open");
    let path = dir.join("store.db");
    let bytes = b"This is not a SQLite database.";
    std::fs::write(&path, bytes).unwrap();
    let handler = ProjectsHandler::with_runtime("damaged-store-on-open".into(), || 7);
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    handler.on_hello_ack(&tests::hello_ack(&descriptor)).await;

    check_damaged_state(&handler).await;
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    handler.catalog_sql.wait().await;
    drop(handler);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn damaged_store_detected_during_a_live_query_stops_store_requests() {
    let (dir, descriptor) = tests::scratch_descriptor("damaged-store-during-query");
    let handler = ProjectsHandler::with_runtime("damaged-store-during-query".into(), || 7);
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(RegistryStore::open(&descriptor).unwrap()),
    );
    assert!(matches!(
        damaged_request(&handler, "enumerate", json!({})).await,
        HandlerOutcome::Response(_)
    ));
    let corrupt = rusqlite::Connection::open(dir.join("store.db")).unwrap();
    corrupt
        .execute_batch(
            "PRAGMA writable_schema=ON;
        UPDATE sqlite_schema SET rootpage=2147483647 WHERE name='project';
        PRAGMA schema_version=1000000;",
        )
        .unwrap();
    drop(corrupt);

    assert_damaged(damaged_request(&handler, "enumerate", json!({})).await);
    check_damaged_state(&handler).await;
    handler.catalog_sql.wait().await;
    drop(handler);
    std::fs::remove_dir_all(dir).unwrap();
}

fn assert_message(text: &str) {
    for point in [
        "kept in sync through engram",
        "brings over nothing from it, not even what was only on this computer",
        "Move the database folder aside and keep it; do not delete it",
        "With a new, empty database",
        "if your other computers are already in sync, this computer will get in sync with them on its own",
        "`ck projects log enable` to do it at once",
        "import your Fonsos first and run `ck projects log enable`",
        "`ck projects log enable --without-agents`, then answer Verify it's you",
    ] {
        assert!(text.contains(point), "missing {point:?} in {text:?}");
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn request(
    handler: &ProjectsHandler,
    route: RouteKey,
    method: &str,
    params: Value,
) -> subc_protocol::ErrorBody {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    match handler.handle_served_request(&body, route).await {
        HandlerOutcome::Error { code, message } => subc_protocol::ErrorBody::new(code, message),
        other => panic!("expected {method} refusal, got {other:?}"),
    }
}

#[test]
fn oldway_refusal_module_startup_and_served_requests() {
    // A current-thread runtime lets the scoped subscriber also see the retry
    // task's store log without installing a subscriber for unrelated tests.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for lease_held in [false, true] {
        let log = Logs::default();
        let output = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || output.clone())
            .finish();
        crate::test_logs::with_default(subscriber, || {
            let (dir, descriptor) = tests::scratch_descriptor("oldway-refusal-module");
            let predecessor = RegistryStore::open(&descriptor).unwrap();
            predecessor
                .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                    tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                    Ok(())
                })
                .unwrap();
            // Opened while still disabled, this handle holds the real lease
            // until dropped; the refused module never opts in to the fixture.
            let holder = lease_held.then_some(predecessor);
            let served = ProjectsHandler::new().unwrap().into_served();
            let handler = &served.0;
            runtime.block_on(async {
                served.on_hello_ack(&tests::hello_ack(&descriptor)).await;
                if lease_held {
                    let opening = served.health().await;
                    assert_eq!(opening.status, HealthStatus::Degraded);
                    assert!(opening.detail.unwrap().contains("lease is held"));
                    drop(holder);
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while handler.health.store_opening.load(Ordering::Acquire) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("lease retry settled");
                }
                let health = served.health().await;
                assert_eq!(health.status, HealthStatus::Failing);
                assert!(handler.health.store_failed.load(Ordering::Relaxed));
                let detail = health.detail.unwrap();
                assert!(detail.starts_with("store_failed: legacy_sharing_unsupported:"));
                assert_message(&detail);
                assert!(handler.store.lock().unwrap().is_none());

                for (key, principal) in [(DIRECT, Principal::Direct), (OTHER, Principal::Unverified)] {
                    let bind = RouteBindRequest::new(
                        RouteHandle::detached(key.0, key.1),
                        subc_protocol::RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },
                        subc_protocol::BindIdentity::new("test", "operator"),
                    ).with_principal(principal);
                    served.on_bind(&bind).await;
                }

                let error = handler.identity_log_status().unwrap_err();
                assert_eq!(error.code, CODE);
                assert_message(&error.message);
                let status = request(handler, DIRECT, "identity_log.status", json!({})).await;
                assert_eq!(status.code, CODE);
                assert_eq!(status.message, error.message);

                let take = json!({"role":"x","expected_epoch":0,"request_id":"11".repeat(16),"reason":"run coordinator"});
                let refused = request(handler, DIRECT, roles::TAKE, take.clone()).await;
                assert_eq!(refused.code, CODE);
                assert_eq!(refused.message, error.message);
                assert_eq!(request(handler, OTHER, roles::TAKE, take).await.code, "caller_forbidden");
                assert_eq!(request(handler, DIRECT, roles::TAKE, json!({})).await.code, "invalid_request");

                // The served handler sends agent.move_abort's initial row
                // lookup through its blocking SQL job.
                let worker = request(handler, DIRECT, move_ops::ABORT, json!({"cut_id":"missing","request_key":"abort"})).await;
                assert_eq!(worker.code, CODE);
                assert_eq!(worker.message, error.message);
            });

            let (exit, stderr) = cli::log_status_against(|method, params| {
                assert_eq!(method, "identity_log.status");
                runtime.block_on(request(handler, DIRECT, method, params))
            });
            assert_eq!(exit, std::process::ExitCode::from(3));
            assert!(stderr.starts_with("legacy_sharing_unsupported: "));
            assert_message(&stderr);

            let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            let line = logged
                .lines()
                .find(|line| line.contains("ERROR store:"))
                .unwrap_or_else(|| panic!("no store error in {logged:?}"));
            assert!(line.contains(CODE), "{line}");
            assert_eq!(
                line.contains("opening projects storage after"),
                lease_held,
                "{line}"
            );
            assert_message(line);

            runtime.block_on(tests::stop_store_tasks(handler));
            drop(served);
            std::fs::remove_dir_all(dir).unwrap();
        });
    }
}
