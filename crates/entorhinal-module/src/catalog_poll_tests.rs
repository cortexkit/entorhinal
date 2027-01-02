use super::*;
use crate::catalog_agent::tests::{install_target::replace_pins, serve_script_free_skill};
use crate::catalog_network::{Limits, RegistryClient};
use crate::catalog_trust::tests::{signed, vectors};
use crate::fake_registry::CatalogTestStore as _;
use crate::fake_registry::{FakeRegistry, Reply};
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::{
    CatalogGeneration, CatalogPin, PreparedPackage, PreparedPlan,
};
use entorhinal_core::catalog_install_target::InstallGenerationGraph;
use entorhinal_core::catalog_pin_source::{CatalogDigests, PinSource};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const REGISTRY: &str = "https://registry.example.invalid";
const SCOPE_KEYS: &str = "/v1/scopes/example";
const COMPROMISE: &str = "2026-10-14T09:00:00Z";
const BEFORE_COMPROMISE: &str = "2026-10-14T08:59:59Z";
const REVOCATION_REASON: &str = "publisher reported a stolen key";

fn clock() -> i64 {
    600_000
}
struct Fixture {
    root: std::path::PathBuf,
    descriptor: cortexkit_store_types::StorageDescriptor,
    slot: Arc<Mutex<Option<RegistryStore>>>,
    fake: FakeRegistry,
    health: Arc<HealthGauges>,
}
impl Fixture {
    async fn new() -> Self {
        let (root, descriptor) = crate::tests::scratch_descriptor("catalog-poll");
        let store = RegistryStore::open(&descriptor).unwrap();
        replace_pins(
            &store,
            vec![entorhinal_core::catalog_agent::CatalogPin {
                name: "@example/hello-skill".into(),
                version: "1.0.0".into(),
                kind: entorhinal_catalog::Kind::Skill,
                role: None,
                source: PinSource::Catalog(CatalogDigests {
                    manifest_sha256: "11".repeat(32),
                    archive_sha256: "22".repeat(32),
                    publisher_fingerprint: "33".repeat(32),
                }),
                root: true,
                range: Some("^1".into()),
            }],
            "poll-skill",
        );
        store
            .catalog_registry_add_test(
                REGISTRY,
                &["@example".into()],
                false,
                "test-registry-1",
                vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                    .as_str()
                    .unwrap(),
                1,
            )
            .unwrap();
        store.catalog_poll_offset(600_000).unwrap();
        let fake = FakeRegistry::start().await;
        fake.serve_vectors();
        let f = Self {
            root,
            descriptor,
            slot: Arc::new(Mutex::new(Some(store))),
            fake,
            health: Arc::default(),
        };
        f.feed();
        f
    }
    fn feed(&self) {
        let feed = Reply {
            headers: vec![("ETag".into(), "\"poll-1\"".into())],
            ..Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                    .to_string(),
            )
        };
        self.fake.serve("/v1/scopes/example/status", feed.clone());
        self.fake.serve("/v1/scopes/example/status?after=1", feed);
    }
    fn worker(&self) -> Worker {
        let url = self.fake.url.clone();
        Worker {
            store: Arc::downgrade(&self.slot),
            health: self.health.clone(),
            clock,
            wake: Arc::default(),
            sql: Arc::default(),
            watches: Arc::default(),
            freshness_wake: Arc::default(),
            pack_wake: Arc::default(),
            defaults_wake: Arc::default(),
            catalog_changes: None,
            provider_resolver: Weak::<crate::fake_daemon::FakeDaemon>::new(),
            defaults: None,
            update_work: None,
            automatic_wake: tokio::sync::Notify::new(),
            checks: Arc::default(),
            feed_deltas: Mutex::default(),
            test_update_caps: None,
            snapshots: tokio::sync::Mutex::new(()),
            commits: Arc::default(),
            sources: Arc::new(move |store, scope| {
                CatalogTrust::with_client(
                    store,
                    scope,
                    RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
                )
            }),
        }
    }

    fn serve_available(&self, after: Option<u64>, versions: &[(&CatalogPin, &str)]) {
        let last = after.unwrap_or_default();
        let records = versions
            .iter()
            .enumerate()
            .map(|(index, (pin, published))| {
                let seq = last + index as u64 + 1;
                let mut document = signed(
                    json!({
                        "schema":"ck-status/v1", "registry_key_id":"test-registry-1",
                        "name":pin.name, "version":pin.version, "archive_sha256":pin.source.catalog().unwrap().archive_sha256,
                        "publisher_key":pin.source.catalog().unwrap().publisher_fingerprint, "sequence":seq,
                        "state":"available", "reason":null, "compromise_from":null,
                        "published_at":published, "changed_at":"2026-10-15T00:00:00Z"
                    }),
                    &vectors("statements")["keys"]["registry_status"][0],
                );
                document["feed_seq"] = json!(seq);
                document
            })
            .collect::<Vec<_>>();
        let path = match after {
            Some(seq) => format!("/v1/scopes/example/status?after={seq}"),
            None => "/v1/scopes/example/status".into(),
        };
        self.fake.serve(
            &path,
            Reply::bytes(
                json!({
                    "schema":"ck-status-feed/v1", "scope":"example",
                    "feed_seq":last + records.len() as u64, "records":records
                })
                .to_string(),
            ),
        );
    }

    fn serve_revocation(&self, compromise_from: Option<&str>) {
        let keys = vectors("record");
        let key = &keys["keys"]["trusted"];
        let revocation = compromise_from.map(|time| {
            json!({
                "reason":REVOCATION_REASON, "compromise_from":time
            })
        });
        self.fake.serve(
            SCOPE_KEYS,
            Reply::bytes(
                json!({"scope":"example", "keys":[{
                    "fingerprint":key["fingerprint"], "public_key":key["public_key_hex"],
                    "valid_from":"2026-01-01T00:00:00Z", "revocation":revocation
                }]})
                .to_string(),
            ),
        );
    }
}

fn revocation_pin(store: &RegistryStore, kind: Kind) -> CatalogPin {
    let vectors = vectors("record");
    let suffix = if kind == Kind::Flow { "flow" } else { "skill" };
    let package = &vectors["packages"][suffix];
    let manifest = package["manifest_text"].as_str().unwrap().as_bytes();
    let digest = crate::catalog_blob::BlobStore::new(store.store_folder())
        .unwrap()
        .publish(manifest)
        .unwrap();
    CatalogPin {
        name: format!("@example/hello-{suffix}"),
        version: "1.0.0".into(),
        kind,
        role: None,
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: digest,
            archive_sha256: package["archive_sha256"].as_str().unwrap().into(),
            publisher_fingerprint: vectors["keys"]["trusted"]["fingerprint"]
                .as_str()
                .unwrap()
                .into(),
        }),
        root: true,
        range: None,
    }
}

fn generation(store: &RegistryStore, id: &str) -> CatalogGeneration {
    store
        .catalog_install_generations()
        .unwrap()
        .into_iter()
        .map(|(generation, _)| generation)
        .find(|generation| generation.generation_id == id)
        .unwrap()
}

fn ready_generation(store: &RegistryStore, id: &str, consumers: &[&str]) -> CatalogGeneration {
    let selection = store.catalog_install_selection().unwrap();
    let detail = PreparedPlan {
        packages: selection
            .closure
            .iter()
            .map(|pin| PreparedPackage {
                pin: pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: false,
            })
            .collect(),
        moves: Value::Null,
        checks: vec![],
        connect_ref: None,
        persona_review: None,
    };
    store
        .catalog_ready_install_generation(
            id,
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph::default(),
            &detail,
            consumers
                .iter()
                .map(|name| (*name).into())
                .collect::<BTreeSet<_>>(),
            clock(),
        )
        .unwrap()
}

async fn completed_pass(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<CompletedPass>,
    number: u64,
    result: Result<(), std::borrow::Cow<'static, str>>,
) -> Value {
    let paused_at = tokio::time::Instant::now();
    // Real time only bounds a broken test; it never drives the simulated schedule.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let completion = loop {
        match receiver.try_recv() {
            Ok(completion) => break completion,
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                panic!("poll completion channel closed before pass {number}")
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "poll pass {number} did not complete"
        );
        // Keep socket I/O runnable instead of letting paused Tokio time jump to
        // the HTTP timeout. Only explicit advance calls drive the poll schedule.
        tokio::task::yield_now().await;
    };
    assert_eq!(completion.number, number, "unexpected completed poll pass");
    assert_eq!(completion.result, result, "poll pass {number}");
    assert_eq!(
        tokio::time::Instant::now(),
        paused_at,
        "HTTP completion advanced the paused clock"
    );
    completion.gauges
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.slot.lock().unwrap().take();
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_publisher_revocation_hourly_degrades_and_blocks_ready() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Skill);
    replace_pins(&store, vec![pin.clone()], "hourly-revocation");
    assert_eq!(ready_generation(&store, "active", &[]).state, "active");
    assert_eq!(
        ready_generation(&store, "ready", &["basal", "cingulate"]).state,
        "ready"
    );
    let legacy = CatalogPin {
        name: "@example/legacy-pack".into(),
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: "55".repeat(32),
            archive_sha256: "66".repeat(32),
            ..pin.source.catalog().unwrap().clone()
        }),
        ..pin.clone()
    };
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-poll-project".into()),
            name: "Poll project".into(),
            ..Default::default()
        })
        .unwrap();
    store
        .with_principal("test")
        .set_project_pack_for_test(json!({
            "op":"project_pack.set", "project_id":"pj-poll-project", "set_at_ms":1, "set_by":"test",
            "pack":entorhinal_core::project_pack::PackIdentity::from_pin(&legacy),
        }))
        .unwrap();
    f.serve_available(None, &[(&pin, COMPROMISE), (&legacy, COMPROMISE)]);
    f.serve_available(Some(2), &[]);
    let worker = f.worker();
    let watches = worker.watches.clone();
    let sql = worker.sql.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(async move { worker.run_polls(Duration::ZERO).await });
    completed_pass(&mut completions, 1, Ok(())).await;
    assert_eq!(generation(&store, "active").state, "active");
    assert!(watches.catalog_generation() > 0);
    let marker = watches.catalog_generation();
    let held = store.catalog_statuses(REGISTRY).unwrap().remove(0);

    // Both versions were published before the first reported cutoff.
    f.serve_revocation(Some("2026-10-14T09:00:01Z"));
    tokio::time::advance(Duration::from_millis(HOUR_MS)).await;
    completed_pass(&mut completions, 2, Ok(())).await;
    assert_eq!(generation(&store, "active").state, "active");
    assert_eq!(watches.catalog_generation(), marker);

    f.serve_revocation(Some(COMPROMISE));
    tokio::time::advance(Duration::from_millis(HOUR_MS)).await;
    completed_pass(&mut completions, 3, Ok(())).await;
    let degraded = generation(&store, "active");
    assert_eq!(degraded.state, "degraded");
    assert_eq!(
        degraded.error.unwrap(),
        json!({
            "code":"pinned_revoked", "name":pin.name, "version":pin.version, "reason":REVOCATION_REASON
        })
    );
    assert_eq!(degraded.pinned_status[0]["name"], pin.name);
    assert_eq!(degraded.pinned_status[0]["state"], "revoked");
    assert_eq!(generation(&store, "ready").state, "ready");
    assert!(matches!(
        store.catalog_ack_install_generation("ready", "basal", clock()),
        Err(entorhinal_core::catalog::CatalogWriteError::Refused(
            "activation_blocked"
        ))
    ));
    assert!(watches.catalog_generation() > marker);
    assert_eq!(
        store.project_pack("pj-poll-project").unwrap()["status"],
        json!({"state":"revoked","blocked":true})
    );
    assert_eq!(
        store.catalog_served_statuses().unwrap()[&(legacy.name, legacy.version)]["blocked"],
        true
    );
    let unchanged = store.catalog_statuses(REGISTRY).unwrap().remove(0);
    assert_eq!(
        (unchanged.canonical, unchanged.signature),
        (held.canonical, held.signature)
    );
    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_publisher_revocation_fast_lane_survives_available_status_and_restart() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Flow);
    replace_pins(&store, vec![pin.clone()], "fast-revocation");
    assert_eq!(ready_generation(&store, "flow", &[]).state, "active");
    f.serve_available(None, &[(&pin, COMPROMISE)]);
    let worker = f.worker();
    let sql = worker.sql.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(worker.run());
    completed_pass(&mut completions, 1, Ok(())).await;
    assert_eq!(generation(&store, "flow").state, "active");

    f.serve_revocation(Some(BEFORE_COMPROMISE));
    tokio::time::advance(Duration::from_millis(FAST_MS)).await;
    completed_pass(&mut completions, 2, Ok(())).await;
    assert_eq!(generation(&store, "flow").state, "degraded");

    f.serve_revocation(None);
    f.serve_available(Some(1), &[(&pin, COMPROMISE)]);
    tokio::time::advance(Duration::from_millis(FAST_MS)).await;
    completed_pass(&mut completions, 3, Ok(())).await;
    assert_eq!(store.catalog_statuses(REGISTRY).unwrap()[0].sequence, 2);
    assert_eq!(generation(&store, "flow").state, "degraded");

    f.fake.serve(
        SCOPE_KEYS,
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    f.serve_available(Some(2), &[(&pin, COMPROMISE)]);
    tokio::time::advance(Duration::from_millis(FAST_MS)).await;
    let failure = completed_pass(
        &mut completions,
        4,
        Err(std::borrow::Cow::Borrowed("registry_http_error")),
    )
    .await;
    assert_eq!(failure["catalogConsecutiveFailures"], 1);
    assert_eq!(store.catalog_statuses(REGISTRY).unwrap()[0].sequence, 3);

    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
    drop(store);
    f.slot.lock().unwrap().take();
    let store = RegistryStore::open(&f.descriptor).unwrap();
    assert_eq!(generation(&store, "flow").state, "degraded");
    assert_eq!(
        store.catalog_served_statuses().unwrap()[&(pin.name, pin.version)]["blocked"],
        true
    );
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_publisher_revocation_without_status_lifts_on_earlier_attestation() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Skill);
    replace_pins(&store, vec![pin.clone()], "provisional-revocation");
    assert_eq!(ready_generation(&store, "provisional", &[]).state, "active");
    f.serve_revocation(Some(COMPROMISE));
    let worker = f.worker();
    let sql = worker.sql.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(worker.run());
    completed_pass(&mut completions, 1, Ok(())).await;
    assert!(store.catalog_statuses(REGISTRY).unwrap().is_empty());
    assert_eq!(generation(&store, "provisional").state, "degraded");
    assert!(generation(&store, "provisional").pinned_status[0]["published_at"].is_null());

    f.serve_available(Some(1), &[(&pin, BEFORE_COMPROMISE)]);
    tokio::time::advance(Duration::from_millis(HOUR_MS)).await;
    completed_pass(&mut completions, 2, Ok(())).await;
    let active = generation(&store, "provisional");
    assert_eq!(active.state, "active");
    assert!(active.error.is_none());
    assert!(active.pinned_status.is_empty());
    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_publisher_revocation_sql_is_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Skill);
    replace_pins(&store, vec![pin], "revocation-sql");
    assert_eq!(ready_generation(&store, "sql", &[]).state, "active");
    f.serve_revocation(Some(COMPROMISE));
    let worker = f.worker();
    let mut trust = finish(crate::catalog_sql::run(
        worker.scope_trust_job(store.clone(), "@example".into()),
    ))
    .await
    .unwrap();
    trust.sql = worker.sql.clone();
    let mut handler = ProjectsHandler::with_runtime("revocation-sql".into(), clock);
    handler.store = f.slot.clone();
    let held = HeldSql::new(store.clone()).await;
    let (refresh, entered) = tracked(trust.poll_scope_revocations());
    tokio::pin!(refresh);
    started(refresh.as_mut(), &entered).await;
    assert!(poll(refresh.as_mut()).is_pending());
    responsive(&handler).await;
    tokio::time::advance(crate::catalog_trust::REVOCATION_SQL_TIMEOUT + Duration::from_millis(1))
        .await;
    assert!(
        matches!(poll(refresh.as_mut()), std::task::Poll::Ready(Err(error)) if error.code() == "catalog_timeout")
    );
    held.finish().await;
    finish(worker.sql.wait()).await;
    assert_eq!(generation(&store, "sql").state, "degraded");
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_deadline_marks_stale_and_notifies_while_http_is_pending() {
    use entorhinal_core::catalog_trust::{CatalogStatus, TrustWrite};
    use std::{future::Future, pin::Pin, task::Poll};
    static NOW: AtomicI64 = AtomicI64::new(1_499_000);
    fn deadline_clock() -> i64 {
        NOW.load(Ordering::Relaxed)
    }
    struct Sink {
        sender: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        cancel: tokio::sync::watch::Sender<bool>,
    }
    #[async_trait::async_trait]
    impl crate::watches::WatchTransport for Sink {
        async fn emit(&self, bytes: Vec<u8>) -> Result<(), crate::HandlerError> {
            self.sender.send(bytes).unwrap();
            Ok(())
        }
        async fn ended(&self) {
            let _ = self.cancel.subscribe().wait_for(|ended| *ended).await;
        }
    }
    async fn next_notice(
        mut watch: Pin<&mut impl Future<Output = subc_client_rs::HandlerOutcome>>,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
    ) -> Value {
        let limit = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            std::future::poll_fn(|cx| {
                assert!(
                    watch.as_mut().poll(cx).is_pending(),
                    "watch ended before freshness notice"
                );
                Poll::Ready(())
            })
            .await;
            if let Ok(bytes) = receiver.try_recv() {
                return serde_json::from_slice(&bytes).unwrap();
            }
            assert!(std::time::Instant::now() < limit,"freshness deadline passed without a status-watch notice while HTTP remained pending");
            tokio::task::yield_now().await;
        }
    }
    NOW.store(1_499_000, Ordering::Relaxed);
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let records = vectors("record");
    let package = &records["packages"]["flow"];
    let manifest = package["manifest_text"].as_str().unwrap().as_bytes();
    crate::catalog_blob::BlobStore::new(store.store_folder())
        .unwrap()
        .publish(manifest)
        .unwrap();
    let pin: entorhinal_core::catalog_agent::CatalogPin = serde_json::from_value(json!({"name":"@example/hello-flow","version":"1.0.0","kind":"flow","manifest_sha256":package["manifest_sha256"],"archive_sha256":package["archive_sha256"],"publisher_fingerprint":records["keys"]["trusted"]["fingerprint"],"root":true,"range":"^1"})).unwrap();
    replace_pins(&store, vec![pin.clone()], "poll-flow");
    store
        .catalog_sync_fast_lane(std::slice::from_ref(&pin), 600_000)
        .unwrap();
    let status = vectors("status")["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["record"]["name"] == pin.name)
        .unwrap()
        .clone();
    store
        .catalog_trust_transaction::<_, entorhinal_core::catalog::CatalogWriteError>(
            "@example",
            |registry, _, _| {
                Ok((
                    (),
                    TrustWrite {
                        statuses: vec![CatalogStatus {
                            name: pin.name.clone(),
                            version: pin.version.clone(),
                            registry_url: registry.url.clone(),
                            sequence: status["record"]["sequence"].as_u64().unwrap(),
                            changed_at: status["record"]["changed_at"].as_str().unwrap().into(),
                            published_at: status["record"]["published_at"].as_str().unwrap().into(),
                            signer_index: 0,
                            canonical: entorhinal_catalog::jcs::to_string(&status["record"])
                                .unwrap(),
                            signature: status["signature"].as_str().unwrap().into(),
                            starter_proof: None,
                        }],
                        confirmed_at_ms: Some(600_000),
                        ..Default::default()
                    },
                ))
            },
        )
        .unwrap();
    assert_eq!(
        store.catalog_next_freshness_deadline().unwrap(),
        Some(1_500_000)
    );
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    f.fake.serve(
        "/v1/scopes/example/status",
        Reply {
            entered: Some(entered.clone()),
            release: Some(release),
            ..Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                    .to_string(),
            )
        },
    );
    let mut worker = f.worker();
    worker.clock = deadline_clock;
    let sql = worker.sql.clone();
    let mut handler = ProjectsHandler::with_runtime("deadline-watch".into(), deadline_clock);
    handler.store = f.slot.clone();
    handler.watches = worker.watches.clone();
    let key = (991, 1);
    handler.route_admissions().insert(
        key,
        crate::RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
    );
    let task = tokio::spawn(worker.run());
    crate::catalog_sql::tests::finish(entered.notified()).await;
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let sink = Sink {
        sender,
        cancel: tokio::sync::watch::channel(false).0,
    };
    let body = json!({"method":crate::watches::CATALOG,"params":{}})
        .to_string()
        .into_bytes();
    let watch = handler.serve_watch(&sink, &body, key);
    tokio::pin!(watch);
    assert_eq!(
        next_notice(watch.as_mut(), &mut receiver).await["kind"],
        "resync"
    );
    NOW.store(1_500_000, Ordering::Relaxed);
    tokio::time::advance(Duration::from_secs(1)).await;
    let changed = next_notice(watch.as_mut(), &mut receiver).await;
    assert_eq!(changed["kind"], "changes");
    assert_eq!(
        changed["changes"],
        json!([{"name":pin.name,"version":pin.version}])
    );
    assert_eq!(
        store.catalog_served_statuses().unwrap()[&(pin.name.clone(), pin.version.clone())]
            ["stale_since_ms"],
        1_500_000
    );
    assert_eq!(
        f.health.catalog.completed_passes.load(Ordering::Relaxed),
        0,
        "the held HTTP pass must not have completed"
    );
    store
        .catalog_trust_transaction::<_, entorhinal_core::catalog::CatalogWriteError>(
            "@example",
            |_, _, _| {
                Ok((
                    (),
                    TrustWrite {
                        confirmed_at_ms: Some(1_500_000),
                        confirmed_scope: true,
                        ..Default::default()
                    },
                ))
            },
        )
        .unwrap();
    let cleared = next_notice(watch.as_mut(), &mut receiver).await;
    assert_eq!(cleared["kind"], "changes");
    assert!(
        store.catalog_served_statuses().unwrap()[&(pin.name.clone(), pin.version.clone())]
            .get("stale_since_ms")
            .is_none()
    );
    assert_eq!(
        store.catalog_next_freshness_deadline().unwrap(),
        Some(2_400_000)
    );
    replace_pins(&store, vec![], "poll-remove-flow");
    assert_eq!(
        next_notice(watch.as_mut(), &mut receiver).await["kind"],
        "changes"
    );
    assert_eq!(store.catalog_next_freshness_deadline().unwrap(), None);
    sink.cancel.send_replace(true);
    assert!(matches!(
        watch.await,
        subc_client_rs::HandlerOutcome::Streamed
    ));
    task.abort();
    let _ = task.await;
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_flow_ten_minute_lane_and_minute_backoff() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let record = vectors("record");
    let package = &record["packages"]["flow"];
    let bytes = package["manifest_text"].as_str().unwrap().as_bytes();
    crate::catalog_blob::BlobStore::new(store.store_folder())
        .unwrap()
        .publish(bytes)
        .unwrap();
    let agent = store.catalog_live_flow_pins().unwrap();
    assert!(agent.is_empty());
    replace_pins(
        &store,
        vec![entorhinal_core::catalog_agent::CatalogPin {
            name: "@example/hello-flow".into(),
            version: "1.0.0".into(),
            kind: entorhinal_catalog::Kind::Flow,
            role: None,
            source: PinSource::Catalog(CatalogDigests {
                manifest_sha256: entorhinal_catalog::sha256_hex(bytes),
                archive_sha256: package["archive_sha256"].as_str().unwrap().into(),
                publisher_fingerprint: record["keys"]["trusted"]["fingerprint"]
                    .as_str()
                    .unwrap()
                    .into(),
            }),
            root: true,
            range: Some("^1".into()),
        }],
        "poll-flow",
    );
    let mut completions = f.health.catalog.completions();
    let worker = f.worker();
    let sql = worker.sql.clone();
    let task = tokio::spawn(worker.run());
    completed_pass(&mut completions, 1, Ok(())).await;
    tokio::time::advance(Duration::from_millis(FAST_MS - 1)).await;
    assert_eq!(f.health.catalog.report()["catalogScopesPolled"], 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    completed_pass(&mut completions, 2, Ok(())).await;
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    let mut number = 3;
    for ms in [600_000, 60_000, 120_000, 240_000, 480_000, 600_000] {
        tokio::time::advance(Duration::from_millis(ms)).await;
        completed_pass(
            &mut completions,
            number,
            Err(std::borrow::Cow::Borrowed("registry_http_error")),
        )
        .await;
        number += 1;
    }
    f.feed();
    tokio::time::advance(Duration::from_millis(600_000)).await;
    completed_pass(&mut completions, number, Ok(())).await;
    task.abort();
    let _ = task.await;
    sql.wait().await;
    let mut no_caps: Value = serde_json::from_slice(bytes).unwrap();
    no_caps["requires"]["capabilities"] = json!([]);
    let mut pin = store.catalog_live_flow_pins().unwrap().remove(0);
    let PinSource::Catalog(d) = &mut pin.source else {
        unreachable!()
    };
    d.manifest_sha256 = crate::catalog_blob::BlobStore::new(store.store_folder())
        .unwrap()
        .publish(no_caps.to_string().as_bytes())
        .unwrap();
    replace_pins(&store, vec![pin], "poll-no-capabilities");
    assert!(
        f.worker().fast_scopes().await.unwrap().is_empty(),
        "a flow with no required capabilities stays on the hourly lane"
    );
    for (failure, ms) in [
        (0, 600_000),
        (1, 60_000),
        (2, 120_000),
        (3, 240_000),
        (4, 480_000),
        (5, 600_000),
        (99, 600_000),
    ] {
        assert_eq!(fast_delay(failure), Duration::from_millis(ms));
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_fast_lane_runs_on_the_first_tick_after_sleep() {
    static NOW: AtomicI64 = AtomicI64::new(600_000);
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Flow);
    replace_pins(&store, vec![pin], "sleep-flow");
    let mut worker = f.worker();
    worker.clock = || NOW.load(Ordering::Relaxed);
    let sql = worker.sql.clone();
    let checks = worker.checks.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(async move { worker.run_polls(Duration::ZERO).await });
    completed_pass(&mut completions, 1, Ok(())).await;

    // Sleep moves wall time but not the monotonic clock. This wake-up runs the
    // loop body once, as a minute tick does, without moving the paused clock.
    NOW.fetch_add(8 * HOUR_MS as i64, Ordering::Relaxed);
    checks.wake.notify_one();
    completed_pass(&mut completions, 2, Ok(())).await;
    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn fast_lane_is_due_by_either_clock_and_keeps_its_backoff() {
    let fast_ms = FAST_MS as i64;
    let mut lane = FastLane::new(Duration::ZERO, 0);
    assert!(lane.is_due(0), "the first poll does not wait");

    lane.schedule(true, 5_000);
    assert!(!lane.is_due(5_000));
    assert!(!lane.is_due(5_000 + fast_ms - 1));
    assert!(lane.is_due(5_000 + fast_ms), "overdue by wall time");
    assert!(lane.is_due(4_999), "the wall clock was set back");

    // A failed poll after waking waits for its own delay again.
    let woke = 5_000 + 8 * HOUR_MS as i64;
    lane.schedule(false, woke);
    assert!(!lane.is_due(woke + 59_999));
    assert!(lane.is_due(woke + 60_000));
    lane.schedule(false, woke);
    assert!(!lane.is_due(woke + 119_999));

    tokio::time::advance(Duration::from_secs(120)).await;
    assert!(lane.is_due(woke), "overdue by monotonic time");
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_fast_lane_failures_do_not_delay_the_first_hourly_retry() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let pin = revocation_pin(&store, Kind::Flow);
    replace_pins(&store, vec![pin], "offline-flow");
    let worker = f.worker();
    let sql = worker.sql.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(async move { worker.run_polls(Duration::ZERO).await });
    completed_pass(&mut completions, 1, Ok(())).await;
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    let failed = || Err(Cow::Borrowed("registry_http_error"));
    // The fast lane fails alone 10, 11, 13, 17, 25, 35, 45 and 55 minutes in.
    for (number, minutes) in (2..).zip([10, 1, 2, 4, 8, 10, 10, 10]) {
        tokio::time::advance(Duration::from_secs(minutes * 60)).await;
        completed_pass(&mut completions, number, failed()).await;
    }
    tokio::time::advance(Duration::from_secs(5 * 60)).await;
    let hourly = completed_pass(&mut completions, 10, failed()).await;
    assert_eq!(
        hourly["catalogConsecutiveFailures"], 9,
        "health still counts the failures of both lanes"
    );
    // The fast lane isn't due for another ten minutes, so this is the hourly
    // lane's retry after its first failure.
    tokio::time::advance(Duration::from_secs(60)).await;
    completed_pass(&mut completions, 11, failed()).await;
    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_fast_lane_successes_do_not_reset_the_hourly_backoff() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let flow = revocation_pin(&store, Kind::Flow);
    // No registry serves this scope, so every hourly pass fails while the
    // flow's own scope stays healthy.
    let mut unmapped = revocation_pin(&store, Kind::Skill);
    unmapped.name = "@other/hello-skill".into();
    replace_pins(&store, vec![flow, unmapped], "one-broken-scope");
    let worker = f.worker();
    let sql = worker.sql.clone();
    let mut completions = f.health.catalog.completions();
    let task = tokio::spawn(async move { worker.run_polls(Duration::ZERO).await });
    let hourly = || Err(Cow::Borrowed("scope_unmapped"));
    completed_pass(&mut completions, 1, hourly()).await;
    // Minutes since the previous pass, and the lane that is due then. The hourly
    // lane fails 0, 1, 3, 7, 15, 31 and 63 minutes in: its delay keeps doubling
    // although the fast lane succeeds in between.
    for (number, (minutes, result)) in (2..).zip([
        (1, hourly()),
        (2, hourly()),
        (4, hourly()),
        (8, hourly()),
        (10, Ok(())),
        (6, hourly()),
        (1, Ok(())),
        (10, Ok(())),
        (10, Ok(())),
        (10, Ok(())),
        (1, hourly()),
    ]) {
        tokio::time::advance(Duration::from_secs(minutes * 60)).await;
        completed_pass(&mut completions, number, result).await;
    }
    task.abort();
    task.await.unwrap_err();
    sql.wait().await;
}

#[tokio::test(start_paused = true)]
async fn startup_hourly_offset_and_backoff_recovers() {
    for (failures, minutes) in [
        (0, 60),
        (1, 1),
        (2, 2),
        (3, 4),
        (9, 256),
        (10, 360),
        (100, 360),
    ] {
        assert_eq!(
            delay(clock(), 600_000, failures),
            Duration::from_secs(minutes * 60)
        );
    }
    let f = Fixture::new().await;
    let mut completions = f.health.catalog.completions();
    assert!(f.health.catalog.report()["catalogLastSuccessMs"].is_null());
    let worker = f.worker();
    let sql = worker.sql.clone();
    let task = tokio::spawn(worker.run());
    let first = completed_pass(&mut completions, 1, Ok(())).await;
    assert_eq!(first["catalogScopesPolled"], 1);
    assert_eq!(first["catalogLastSuccessMs"], 600_000);
    tokio::time::advance(Duration::from_millis(HOUR_MS - 1)).await;
    assert_eq!(f.health.catalog.report()["catalogScopesPolled"], 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    let hourly = completed_pass(&mut completions, 2, Ok(())).await;
    assert_eq!(hourly["catalogScopesPolled"], 2);
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    for (minutes, count) in [(60, 1), (1, 2), (2, 3), (4, 4)] {
        tokio::time::advance(Duration::from_secs(minutes * 60)).await;
        let failed = completed_pass(
            &mut completions,
            count + 2,
            Err(std::borrow::Cow::Borrowed("registry_http_error")),
        )
        .await;
        assert_eq!(failed["catalogConsecutiveFailures"], count);
        assert_eq!(failed["catalogLastError"], "registry_http_error");
    }
    f.feed();
    tokio::time::advance(Duration::from_secs(8 * 60)).await;
    let recovered = completed_pass(&mut completions, 7, Ok(())).await;
    assert_eq!(recovered["catalogConsecutiveFailures"], 0);
    assert!(recovered["catalogLastError"].is_null());
    let count = recovered["catalogScopesPolled"].as_u64().unwrap();
    tokio::time::advance(Duration::from_secs(3600)).await;
    let hourly = completed_pass(&mut completions, 8, Ok(())).await;
    assert_eq!(hourly["catalogScopesPolled"], count + 1);
    task.abort();
    task.await.unwrap_err();
    // Aborting the task leaves its blocking SQL jobs (the freshness timer's
    // among them) running on side threads; wait for them before the fixture
    // deletes the store's folder.
    sql.wait().await;
    assert_eq!(delay(0, 600_000, 0), Duration::from_secs(600));
    assert_eq!(delay(600_000, 600_000, 0), Duration::from_secs(3600));
    assert_eq!(delay(-1, 600_000, 0), Duration::from_millis(600_001));
}
#[tokio::test]
async fn catalog_poll_update_appears_after_verified_new_release() {
    let f = Fixture::new().await;
    crate::catalog_agent::tests::serve_script_free_skill(&f.fake, "@example/hello-skill", "2.0.0");
    let mut worker = f.worker();
    worker.test_update_caps = Some(vec!["cap/example.read@1".into()]);
    let installed = || {
        json!(worker
            .store()
            .unwrap()
            .catalog_installed(entorhinal_core::catalog_use::Membership::Local(None))
            .unwrap())
    };
    assert!(installed()["packages"][0].get("update").is_none());
    worker.pass().await.unwrap();
    assert_eq!(
        installed()["packages"][0]["update"],
        json!({"version":"2.0.0","approval_here":"needed"})
    );
}

const UPDATE_A: &str = "@example/hello-skill";
const UPDATE_B: &str = "@example/other-skill";
const UPDATE_FEED: &str = "/v1/scopes/example/status";

thread_local! {
    static UPDATE_CLOCK: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
}

fn next_update_hour() -> i64 {
    UPDATE_CLOCK.set(UPDATE_CLOCK.get() + HOUR_MS as i64);
    UPDATE_CLOCK.get()
}

impl Fixture {
    fn update_worker(&self) -> Worker {
        UPDATE_CLOCK.set(clock());
        let mut worker = self.worker();
        worker.clock = || UPDATE_CLOCK.get();
        worker.test_update_caps = Some(vec!["cap/example.read@1".into()]);
        worker
    }

    fn serve_listing(&self, name: &str, versions: &[Value]) {
        self.fake.serve(
            &format!("/v1/packages/{}", &name[1..]),
            Reply::bytes(json!({"name":name,"versions":versions}).to_string()),
        );
    }

    fn serve_unchanged(&self, seq: u64) {
        self.fake.serve(
            &format!("{UPDATE_FEED}?after={seq}"),
            Reply {
                status: 304,
                ..Reply::bytes("")
            },
        );
    }

    fn serve_update_delta(&self, after: u64, release: &Value) {
        let seq = after + 1;
        let mut record = release["status"].clone();
        record["feed_seq"] = json!(seq);
        self.fake.serve(
            &format!("{UPDATE_FEED}?after={after}"),
            Reply {
                headers: vec![("ETag".into(), format!("\"poll-{seq}\""))],
                ..Reply::bytes(
                    json!({
                        "schema":"ck-status-feed/v1", "scope":"example", "feed_seq":seq,
                        "records":[record],
                    })
                    .to_string(),
                )
            },
        );
    }

    fn assert_update_calls(&self, feed: &[&str], listings: &[&str]) {
        let calls = std::mem::take(&mut *self.fake.calls.lock().unwrap());
        let feeds: Vec<_> = calls
            .iter()
            .filter(|path| path.starts_with(UPDATE_FEED))
            .collect();
        assert_eq!(feeds, feed, "status calls in {calls:?}");
        let packages = calls
            .iter()
            .filter(|path| path.starts_with("/v1/packages/"));
        if listings.is_empty() {
            assert_eq!(
                packages.count(),
                0,
                "expected no package calls in {calls:?}"
            );
        } else {
            let mut actual: Vec<_> = packages
                .filter(|path| path.split('/').count() == 5)
                .collect();
            let mut expected: Vec<_> = listings
                .iter()
                .map(|name| format!("/v1/packages/{}", &name[1..]))
                .collect();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(
                actual,
                expected.iter().collect::<Vec<_>>(),
                "listing calls in {calls:?}"
            );
        }
    }

    async fn install_two_skills(&self, worker: &Worker) {
        let store = worker.store().unwrap();
        let mut trust = (worker.sources)(store.clone(), "@example").unwrap();
        let mut pins = Vec::new();
        for name in [UPDATE_A, UPDATE_B] {
            serve_script_free_skill(&self.fake, name, "1.0.0");
            let verified = trust.verify_version(name, "1.0.0").await.unwrap();
            pins.push(crate::catalog_install_target::package_pin(&verified, true).unwrap());
        }
        replace_pins(&store, pins, "delta-two-skills");
        self.fake.calls.lock().unwrap().clear();
    }
}

fn update_version(store: &RegistryStore, name: &str) -> Option<String> {
    store
        .catalog_auto_update_offer(name)
        .unwrap()
        .map(|offer| offer.pin.version)
}

#[derive(Default)]
struct OfflineUpdateDaemon(AtomicU64);

#[async_trait::async_trait]
impl crate::catalog_consumer::ConsumerDiscovery for OfflineUpdateDaemon {
    async fn table(
        &self,
    ) -> Result<Arc<crate::module_table::ModuleTable>, crate::log_client::TransportError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Err(crate::log_client::TransportError::Unavailable)
    }

    async fn open(
        &self,
        _: &str,
    ) -> Result<Arc<dyn crate::log_client::LogTransport>, crate::log_client::TransportError> {
        Err(crate::log_client::TransportError::Unavailable)
    }
}

#[tokio::test]
async fn catalog_poll_unchanged_304_skips_hourly_and_manual_listings() {
    let f = Fixture::new().await;
    f.serve_listing(UPDATE_A, &[]);
    let worker = f.update_worker();
    let store = worker.store().unwrap();
    let mut handler = ProjectsHandler::with_runtime("delta-manual".into(), worker.clock);
    handler.store = f.slot.clone();
    handler.catalog_agent.sources = worker.sources.clone();
    let daemon = Arc::new(OfflineUpdateDaemon::default());
    handler.catalog_agent.consumers = daemon.clone();

    handler.catalog_poll_once().await.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[UPDATE_A]);
    let previous = store.catalog_update_poll_previous().unwrap().unwrap();
    assert_eq!(
        previous.scope_feeds["@example"].etag.as_deref(),
        Some("\"poll-1\"")
    );
    assert_eq!(previous.status.unwrap().checked_at_ms, clock());
    assert_eq!(update_version(&store, UPDATE_A), None);

    f.serve_unchanged(1);
    let hourly = next_update_hour();
    handler.catalog_poll_once().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[]);
    assert_eq!(
        store.catalog_update_check_progress(false).unwrap().0,
        Some(hourly)
    );

    let manual = next_update_hour();
    handler.start_catalog_poll_on_manual_check().await;
    let done = handler.catalog_update_checks.automatic_done.notified();
    tokio::pin!(done);
    done.as_mut().enable();
    let reply = handler.catalog_check_updates(json!({})).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reply).unwrap()["result"]["state"],
        "started"
    );
    tokio::time::timeout(Duration::from_secs(10), done)
        .await
        .unwrap();
    handler.stop_catalog_poll().await;
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[]);
    let current = store.catalog_update_poll_previous().unwrap().unwrap();
    let status = current.status.unwrap();
    assert!(status.complete);
    assert_eq!(status.checked_at_ms, manual);
    assert_eq!(current.scope_feeds, previous.scope_feeds);
    assert_eq!(update_version(&store, UPDATE_A), None);
    assert_eq!(daemon.0.load(Ordering::Relaxed), 0);
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|request| {
                request
                    .to_ascii_lowercase()
                    .contains("if-none-match: \"poll-1\"")
            })
            .count(),
        2
    );
}

#[tokio::test]
async fn catalog_poll_unchanged_304_preserves_pending_offer_and_settings() {
    let f = Fixture::new().await;
    let mut worker = f.update_worker();
    f.install_two_skills(&worker).await;
    serve_script_free_skill(&f.fake, UPDATE_A, "2.0.0");
    let store = worker.store().unwrap();
    worker.pass().await.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[UPDATE_A, UPDATE_B]);
    assert_eq!(update_version(&store, UPDATE_A).as_deref(), Some("2.0.0"));
    assert_eq!(update_version(&store, UPDATE_B), None);

    next_update_hour();
    f.serve_unchanged(1);
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[]);
    let mut poll = store.catalog_update_poll_previous().unwrap().unwrap();
    assert_eq!(poll.caps, ["cap/example.read@1"]);
    assert_eq!(poll.platform, std::env::consts::OS);
    assert_eq!(poll.candidates.len(), 1);
    assert_eq!(update_version(&store, UPDATE_A).as_deref(), Some("2.0.0"));
    assert_eq!(update_version(&store, UPDATE_B), None);

    poll.platform = "previous-platform".into();
    store.catalog_save_update_poll(&poll).unwrap();
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
    assert_eq!(update_version(&store, UPDATE_A).as_deref(), Some("2.0.0"));

    // A changed capability set invalidates only the package with an attempt.
    next_update_hour();
    worker.test_update_caps = Some(Vec::new());
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
    assert_eq!(update_version(&store, UPDATE_A), None);

    // A prior attempt is not reusable after a delta, even when its own name
    // was not among the changed records.
    let release = serve_script_free_skill(&f.fake, UPDATE_B, "2.0.0");
    f.serve_update_delta(1, &release);
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(
        &["/v1/scopes/example/status?after=1"],
        &[UPDATE_A, UPDATE_B],
    );
}

async fn incremental_check(fast_first: bool) {
    let f = Fixture::new().await;
    let worker = f.update_worker();
    f.install_two_skills(&worker).await;
    f.serve_listing(UPDATE_A, &[]);
    worker.pass().await.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[UPDATE_A, UPDATE_B]);

    let release = serve_script_free_skill(&f.fake, UPDATE_B, "2.0.0");
    f.serve_update_delta(1, &release);
    let mut expected = "/v1/scopes/example/status?after=1";
    if fast_first {
        let (fresh, status) = worker.scopes(vec!["@example".into()]).await;
        status.unwrap();
        assert_eq!(fresh, BTreeSet::from(["@example".into()]));
        f.assert_update_calls(&[expected], &[]);
        f.serve_unchanged(2);
        expected = "/v1/scopes/example/status?after=2";
    }
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&[expected], &[UPDATE_B]);
    let store = worker.store().unwrap();
    let poll = store.catalog_update_poll_previous().unwrap().unwrap();
    assert_eq!(poll.scope_feeds["@example"].feed_seq, 2);
    assert_eq!(
        poll.checked_packages,
        BTreeSet::from([UPDATE_A.into(), UPDATE_B.into()])
    );
    assert!(poll.status.unwrap().complete);
    assert_eq!(update_version(&store, UPDATE_B).as_deref(), Some("2.0.0"));
}

#[tokio::test]
async fn catalog_poll_incremental_200_fetches_only_the_changed_package() {
    incremental_check(false).await;
}

#[tokio::test]
async fn catalog_poll_fast_lane_hands_off_delta_to_hourly_304() {
    incremental_check(true).await;
}

async fn baseline_update_check() -> (Fixture, Worker) {
    let f = Fixture::new().await;
    let worker = f.update_worker();
    f.serve_listing(UPDATE_A, &[]);
    worker.pass().await.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[UPDATE_A]);
    f.serve_unchanged(1);
    next_update_hour();
    (f, worker)
}

#[tokio::test]
async fn catalog_poll_unchanged_304_refetches_after_publisher_revocation() {
    let (f, worker) = baseline_update_check().await;
    let store = worker.store().unwrap();
    let previous = store.catalog_update_poll_previous().unwrap().unwrap();
    f.serve_revocation(Some(COMPROMISE));
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
    let current = store.catalog_update_poll_previous().unwrap().unwrap();
    assert_ne!(
        current.scope_feeds["@example"].revocations_digest,
        previous.scope_feeds["@example"].revocations_digest
    );
}

#[tokio::test]
async fn catalog_poll_unchanged_304_refetches_after_selection_change() {
    let (f, worker) = baseline_update_check().await;
    let store = worker.store().unwrap();
    let mut pins = store.catalog_install_selection().unwrap().closure;
    let mut other = pins[0].clone();
    other.name = UPDATE_B.into();
    pins.push(other);
    replace_pins(&store, pins, "delta-selection-change");
    f.serve_listing(UPDATE_B, &[]);
    worker.pass().await.unwrap();
    f.assert_update_calls(
        &["/v1/scopes/example/status?after=1"],
        &[UPDATE_A, UPDATE_B],
    );
}

#[tokio::test]
async fn catalog_poll_unchanged_304_refetches_unproven_previous_results() {
    use entorhinal_core::catalog_updates::UpdatePoll;
    let (f, worker) = baseline_update_check().await;
    let store = worker.store().unwrap();
    let alterations: [fn(&mut UpdatePoll); 7] = [
        |poll| poll.status.as_mut().unwrap().complete = false,
        |poll| {
            poll.checked_packages.remove(UPDATE_A);
        },
        |poll| {
            poll.checked_versions
                .insert(UPDATE_A.into(), "0.1.0".into());
        },
        |poll| poll.scope_feeds.get_mut("@example").unwrap().etag = None,
        |poll| {
            poll.scope_feeds.get_mut("@example").unwrap().registry_url =
                "https://replacement.example.invalid".into()
        },
        |poll| {
            poll.scope_feeds
                .get_mut("@example")
                .unwrap()
                .registry_incarnation = "previous-registry".into()
        },
        |poll| poll.scope_feeds.clear(),
    ];
    for alter in alterations {
        let mut poll = store.catalog_update_poll_previous().unwrap().unwrap();
        alter(&mut poll);
        store.catalog_save_update_poll(&poll).unwrap();
        worker.pass().await.unwrap();
        f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
        next_update_hour();
    }
}

#[tokio::test]
async fn catalog_poll_manual_precheck_failure_falls_back_to_listings() {
    let (f, worker) = baseline_update_check().await;
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    let (poll, error) = worker
        .discover_updates(false, &BTreeSet::new())
        .await
        .unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
    assert!(error.is_none());
    assert!(poll.status.unwrap().complete);
}

#[tokio::test]
async fn catalog_poll_manual_without_previous_etag_keeps_listing_only() {
    let (f, worker) = baseline_update_check().await;
    let store = worker.store().unwrap();
    let mut previous = store.catalog_update_poll_previous().unwrap().unwrap();
    previous.scope_feeds.get_mut("@example").unwrap().etag = None;
    store.catalog_save_update_poll(&previous).unwrap();
    let (poll, error) = worker
        .discover_updates(false, &BTreeSet::new())
        .await
        .unwrap();
    f.assert_update_calls(&[], &[UPDATE_A]);
    assert!(error.is_none());
    assert_eq!(
        poll.scope_feeds["@example"].etag.as_deref(),
        Some("\"poll-1\"")
    );
}

#[tokio::test]
async fn catalog_poll_feed_without_current_etag_refetches() {
    let (f, worker) = baseline_update_check().await;
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply::bytes(
            json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                .to_string(),
        ),
    );
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[UPDATE_A]);
    let current = worker
        .store()
        .unwrap()
        .catalog_update_poll_previous()
        .unwrap()
        .unwrap();
    assert_eq!(current.scope_feeds["@example"].etag, None);
}

#[tokio::test]
async fn catalog_poll_unchanged_304_refetches_after_delta_is_lost_on_restart() {
    let (f, worker) = baseline_update_check().await;
    let release = serve_script_free_skill(&f.fake, UPDATE_A, "2.0.0");
    f.serve_update_delta(1, &release);
    worker.scopes(vec!["@example".into()]).await.1.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[]);
    drop(worker);

    let restarted = f.update_worker();
    next_update_hour();
    f.serve_unchanged(2);
    restarted.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=2"], &[UPDATE_A]);
    assert_eq!(
        update_version(&restarted.store().unwrap(), UPDATE_A).as_deref(),
        Some("2.0.0")
    );
}

#[tokio::test]
async fn catalog_poll_listing_does_not_checkpoint_concurrent_feed_advance() {
    use entorhinal_core::catalog_trust::TrustWrite;

    let f = Fixture::new().await;
    let worker = f.update_worker();
    worker.scopes(vec!["@example".into()]).await.1.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[]);
    let store = worker.store().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    f.fake.serve(
        "/v1/packages/example/hello-skill",
        Reply {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            ..Reply::bytes(json!({"name":UPDATE_A,"versions":[]}).to_string())
        },
    );
    let fresh = BTreeSet::new();
    let (checked, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(worker.discover_updates(false, &fresh), async {
            entered.notified().await;
            store
                .catalog_trust_transaction::<_, CatalogError>("@example", |_, _, cursor| {
                    assert_eq!(cursor, Some(1));
                    Ok((
                        (),
                        TrustWrite {
                            feed_seq: Some(2),
                            feed_etag: Some("\"poll-2\"".into()),
                            ..Default::default()
                        },
                    ))
                })
                .unwrap();
            release.notify_one();
        })
    })
    .await
    .unwrap();
    let (poll, error) = checked.unwrap();
    assert!(error.is_none());
    assert!(poll.status.as_ref().unwrap().complete);
    assert_eq!(poll.scope_feeds["@example"].feed_seq, 1);
    assert_eq!(store.catalog_feed_seq("@example").unwrap(), Some(2));
    worker.save_updates(poll).await.unwrap();
    f.assert_update_calls(&[], &[UPDATE_A]);

    f.serve_unchanged(2);
    serve_script_free_skill(&f.fake, UPDATE_A, "2.0.0");
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=2"], &[UPDATE_A]);
    assert_eq!(update_version(&store, UPDATE_A).as_deref(), Some("2.0.0"));
}

#[tokio::test]
async fn catalog_poll_full_feed_does_not_prove_an_incremental_delta() {
    let (f, worker) = baseline_update_check().await;
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 410,
            ..Reply::bytes(json!({"error":{"code":"feed_after_unavailable"}}).to_string())
        },
    );
    f.fake.serve(
        UPDATE_FEED,
        Reply {
            headers: vec![("ETag".into(), "\"poll-2\"".into())],
            ..Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":2,"records":[]})
                    .to_string(),
            )
        },
    );
    worker.pass().await.unwrap();
    f.assert_update_calls(
        &["/v1/scopes/example/status?after=1", UPDATE_FEED],
        &[UPDATE_A],
    );
}

#[tokio::test]
async fn catalog_poll_incremental_200_rechecks_attempt_when_dependency_appears() {
    use crate::catalog_agent::tests::app_install::review_v2_tests::{
        flow_release, persona_release,
    };
    const PERSONA: &str = "@example/update-persona";
    const FLOW: &str = "@example/update-flow";

    let f = Fixture::new().await;
    let worker = f.update_worker();
    let store = worker.store().unwrap();
    let mut pins = store.catalog_install_selection().unwrap().closure;
    pins[0].name = PERSONA.into();
    pins[0].kind = Kind::Persona;
    replace_pins(&store, pins, "delta-persona");
    let offer = persona_release(&f.fake, PERSONA, "2.0.0", &[(FLOW, ">=2.0.0")], None);
    f.serve_listing(PERSONA, &[offer]);
    let old = flow_release(&f.fake, FLOW, "1.0.0", "flow.js", b"return 1;", None);
    f.serve_listing(FLOW, &[old]);
    worker.pass().await.unwrap();
    f.assert_update_calls(&[UPDATE_FEED], &[PERSONA, FLOW]);
    let poll = store.catalog_update_poll_previous().unwrap().unwrap();
    assert!(poll.status.unwrap().complete);
    assert_eq!(poll.packages[PERSONA][0].version, "2.0.0");
    assert!(poll.packages[PERSONA][0].dependencies.is_empty());
    assert_eq!(update_version(&store, PERSONA), None);

    // A changed dependency checkpoint invalidates the attempt even when no
    // dependency release satisfied the requirement.
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            headers: vec![("ETag".into(), "\"changed-1\"".into())],
            ..Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                    .to_string(),
            )
        },
    );
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[PERSONA, FLOW]);
    assert_eq!(update_version(&store, PERSONA), None);

    let major = flow_release(&f.fake, FLOW, "2.0.0", "flow.js", b"return 2;", None);
    f.serve_update_delta(1, &major);
    f.serve_listing(FLOW, &[major]);
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=1"], &[PERSONA, FLOW]);
    assert_eq!(update_version(&store, PERSONA).as_deref(), Some("2.0.0"));

    // Both the offer and its dependency are needed to reproduce the fit.
    f.serve_unchanged(2);
    next_update_hour();
    worker.pass().await.unwrap();
    f.assert_update_calls(&["/v1/scopes/example/status?after=2"], &[]);
    assert_eq!(update_version(&store, PERSONA).as_deref(), Some("2.0.0"));
}

#[tokio::test]
async fn catalog_poll_update_check_reads_a_scopes_keys_once() {
    let f = Fixture::new().await;
    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    let mut pins = store.catalog_install_selection().unwrap().closure;
    let mut other = pins[0].clone();
    other.name = "@example/other-skill".into();
    pins.push(other);
    replace_pins(&store, pins.clone(), "two-skills");
    for pin in &pins {
        crate::catalog_agent::tests::serve_script_free_skill(&f.fake, &pin.name, "2.0.0");
    }
    let mut worker = f.worker();
    worker.test_update_caps = Some(vec!["cap/example.read@1".into()]);
    let _ = worker.maybe_updates(true, &BTreeSet::new()).await;

    let calls = f.fake.calls.lock().unwrap().clone();
    // A release's manifest is requested only after its publisher was checked.
    let checked = calls.iter().filter(|path| path.ends_with("/2.0.0/ck.json"));
    assert_eq!(checked.count(), 2, "{calls:?}");
    let keys = calls.iter().filter(|path| *path == SCOPE_KEYS);
    assert_eq!(keys.count(), 1, "{calls:?}");
}

#[tokio::test]
async fn catalog_poll_update_check_runs_after_the_clock_is_set_back() {
    let f = Fixture::new().await;
    crate::catalog_agent::tests::serve_script_free_skill(&f.fake, "@example/hello-skill", "2.0.0");
    let mut worker = f.worker();
    worker.test_update_caps = Some(vec!["cap/example.read@1".into()]);
    let checks = || {
        let calls = std::mem::take(&mut *f.fake.calls.lock().unwrap());
        let listing = "/v1/packages/example/hello-skill";
        calls.iter().filter(|path| *path == listing).count()
    };
    worker.maybe_updates(true, &BTreeSet::new()).await.unwrap();
    assert_eq!(checks(), 1);
    worker.maybe_updates(true, &BTreeSet::new()).await.unwrap();
    assert_eq!(checks(), 0, "the last check is recent");

    let store = f.slot.lock().unwrap().as_ref().unwrap().clone();
    store
        .apply_entry("fixture.clock-was-ahead", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE catalog_update_poll
                 SET snapshot=json_set(snapshot,'$.status.checked_at_ms',?1)",
                [clock() + 86_400_000],
            )
        })
        .unwrap();
    worker.maybe_updates(true, &BTreeSet::new()).await.unwrap();
    assert_eq!(checks(), 1, "a check dated tomorrow held up the next one");
}

#[tokio::test]
async fn catalog_poll_retry_repeats_a_failed_update_check_within_ten_minutes() {
    let f = Fixture::new().await;
    let listing = "/v1/packages/example/hello-skill";
    f.fake.serve(
        listing,
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    let mut worker = f.worker();
    worker.test_update_caps = Some(vec!["cap/example.read@1".into()]);
    let checked = || {
        let calls = std::mem::take(&mut *f.fake.calls.lock().unwrap());
        calls.iter().any(|path| path == listing)
    };
    // The fixture's clock stands still, so every pass is within ten minutes of
    // the first check.
    for _ in 0..2 {
        assert!(worker.pass().await.is_err());
        assert!(checked(), "a failed pass must have asked the registry");
    }

    crate::catalog_agent::tests::serve_script_free_skill(&f.fake, "@example/hello-skill", "2.0.0");
    worker.pass().await.unwrap();
    assert!(checked(), "the retry reported success without checking");
    let installed = json!(worker
        .store()
        .unwrap()
        .catalog_installed(entorhinal_core::catalog_use::Membership::Local(None))
        .unwrap());
    assert_eq!(installed["packages"][0]["update"]["version"], "2.0.0");

    worker.pass().await.unwrap();
    assert!(!checked(), "a successful check is not repeated so soon");
}

#[tokio::test]
async fn stored_offset_survives_reopen_and_not_modified_changes_nothing() {
    let f = Fixture::new().await;
    assert_eq!(f.worker().offset().await.unwrap(), 600_000);
    f.worker().pass().await.unwrap();
    f.slot.lock().unwrap().take();
    let store = RegistryStore::open(&f.descriptor).unwrap();
    assert_eq!(store.catalog_poll_offset(999_999).unwrap(), 600_000);
    *f.slot.lock().unwrap() = Some(store.clone());
    f.fake.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 304,
            headers: vec![("ETag".into(), "\"ignored\"".into())],
            ..Reply::bytes("")
        },
    );
    f.worker().pass().await.unwrap();
    assert_eq!(store.catalog_feed_seq("@example").unwrap(), Some(1));
    assert_eq!(
        store.catalog_feed_etag("@example").unwrap().as_deref(),
        Some("\"poll-1\"")
    );
    assert!(store
        .catalog_statuses("https://registry.example.invalid")
        .unwrap()
        .is_empty());
    assert!(f.fake.requests.lock().unwrap().iter().any(|r| r
        .contains("If-None-Match: \"poll-1\"")
        || r.contains("if-none-match: \"poll-1\"")));
}
#[tokio::test]
async fn catalog_poll_stores_compromise_after_a_refusal_and_blocks_the_status_request() {
    let f = Fixture::new().await;
    let worker = f.worker();
    let store = worker.store().unwrap();
    let key_id = "test-registry-1";
    let vectors = vectors("status");
    let key = vectors["registry_keys"][key_id]["public_key_hex"]
        .as_str()
        .unwrap();
    let compromise = crate::fake_registry::registry_key(REGISTRY, key_id, key, Some(COMPROMISE));
    let mut invalid = crate::fake_registry::registry_key(REGISTRY, key_id, key, None);
    invalid["signature"] = json!("00".repeat(64));
    f.fake.serve(
        "/v1/registry/keys",
        Reply::bytes(crate::fake_registry::key_list(REGISTRY, &[invalid, compromise]).to_string()),
    );

    let outcome = worker.pass().await;
    assert_eq!(outcome, Err(Cow::Borrowed("signature_invalid")));
    assert_eq!(f.health.catalog.finish(outcome, clock()), 1);
    assert_eq!(
        f.health.catalog.report()["catalogLastError"],
        "signature_invalid"
    );
    assert!(store.catalog_feed_seq("@example").unwrap().is_none());
    assert!(!f
        .fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|path| path.starts_with("/v1/scopes/example/status")));
    let registry = store.catalog_registries().unwrap().remove(0);
    assert_eq!(
        registry
            .status_keys()
            .into_iter()
            .find(|key| key.key_id == key_id)
            .unwrap()
            .authority,
        entorhinal_catalog::status::StatusAuthority::Online { compromised: true }
    );
}

#[tokio::test]
async fn catalog_poll_defaults_trust_job_does_not_return_a_store_handle() {
    let f = Fixture::new().await;
    let worker = f.worker();
    let store = worker.store().unwrap();
    let builtin = crate::catalog_trust::CORTEXKIT_REGISTRY;
    assert!(store
        .catalog_registry_bootstrap(
            builtin.url,
            builtin.scope,
            &[crate::fake_registry::root()],
            clock(),
        )
        .unwrap());

    let trust = crate::catalog_sql::run(worker.defaults_trust_job(store))
        .await
        .unwrap()
        .expect("the configured registry enables defaults polling");
    worker.sql.wait().await;
    drop(f.slot.lock().unwrap().take());
    drop(RegistryStore::open(&f.descriptor).expect("idle defaults job result retained the store"));
    drop(trust);
}

#[tokio::test]
async fn catalog_poll_scope_trust_job_does_not_return_a_store_handle() {
    let f = Fixture::new().await;
    let worker = f.worker();
    let job = worker.scope_trust_job(worker.store().unwrap(), "@example".into());
    let trust = crate::catalog_sql::run(job).await.unwrap();
    worker.sql.wait().await;
    drop(f.slot.lock().unwrap().take());
    drop(RegistryStore::open(&f.descriptor).expect("idle scope job result retained the store"));
    drop(trust);
}

#[tokio::test]
async fn gated_http_holds_neither_store_nor_handler_lease() {
    let f = Fixture::new().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    f.fake.serve(
        "/v1/scopes/example/status",
        Reply {
            release: Some(gate.clone()),
            entered: Some(entered.clone()),
            ..Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                    .to_string(),
            )
        },
    );
    let worker = f.worker();
    let entry = entered.notified();
    tokio::pin!(entry);
    entry.as_mut().enable();
    let mut task = tokio::spawn(async move { worker.pass().await });
    tokio::select! {
        () = &mut entry => {},
        result = &mut task => panic!("HTTP poll completed before reaching its reply gate: {result:?}"),
    }
    f.slot.lock().unwrap().take();
    let reopened =
        RegistryStore::open(&f.descriptor).expect("an HTTP await retained the store lease");
    drop(reopened);
    gate.notify_one();
    assert_eq!(
        task.await.unwrap(),
        Err(std::borrow::Cow::Borrowed("store_unavailable"))
    );
}

#[tokio::test(start_paused = true)]
async fn hello_ack_starts_catalog_poll_once() {
    use subc_client_rs::ModuleHandler;
    let f = Fixture::new().await;
    let builtin = crate::catalog_trust::CORTEXKIT_REGISTRY;
    assert!(f
        .slot
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .catalog_registry_bootstrap(
            "https://operator.example",
            builtin.scope,
            &[crate::fake_registry::root()],
            clock(),
        )
        .unwrap());
    f.fake.serve(
        "/v1/registry/defaults",
        Reply {
            status: 404,
            ..Reply::bytes(json!({"error":{"code":"defaults_unset"}}).to_string())
        },
    );
    let sources = f.worker().sources;
    f.slot.lock().unwrap().take();
    let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), clock);
    let mut completions = handler.health.catalog.completions();
    handler.catalog_agent.sources = sources;
    handler
        .on_hello_ack(&crate::tests::hello_ack(&f.descriptor))
        .await;
    let first = completed_pass(&mut completions, 1, Ok(())).await;
    assert_eq!(first["catalogScopesPolled"], 1);
    assert_eq!(
        f.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|path| path.as_str() == "/v1/registry/defaults")
            .count(),
        1
    );
    handler.start_catalog_poll();
    assert_eq!(handler.health.catalog.report()["catalogScopesPolled"], 1);
    assert_eq!(
        handler.health().await.metrics.unwrap()["catalogLastSuccessMs"],
        600_000
    );
    crate::tests::stop_store_tasks(&handler).await;
    handler.store.lock().unwrap().take();
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_clock_sql_does_not_occupy_runtime() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    let f = finish(Fixture::new()).await;
    let worker = f.worker();
    let store = worker.store().unwrap();
    let handler = ProjectsHandler::with_runtime("poll-held-sql".into(), clock);
    *handler.store.lock().unwrap() = Some(store.clone());
    let held = HeldSql::new(store).await;
    let (request, entered) = tracked(worker.offset());
    let mut request = Box::pin(request);
    started(request.as_mut(), &entered).await;
    assert!(poll(request.as_mut()).is_pending());
    responsive(&handler).await;
    held.finish().await;
    assert_eq!(finish(request).await.unwrap(), 600_000);
}

/// Lets sockets and blocking SQL jobs finish while the paused clock stands still.
async fn until(what: &str, ready: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !ready() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::task::yield_now().await;
    }
}

/// Moves the paused clock one second at a time, giving any work that each
/// second starts some real time to run.
async fn advance_seconds(seconds: u64) {
    for _ in 0..seconds {
        tokio::time::advance(Duration::from_secs(1)).await;
        let until = std::time::Instant::now() + Duration::from_millis(20);
        while std::time::Instant::now() < until {
            tokio::task::yield_now().await;
        }
    }
}

impl ProjectsHandler {
    pub(crate) async fn assert_signed_install_backoff(
        &self,
        fake: &FakeRegistry,
        name: &str,
        version: &str,
        expected: &str,
    ) {
        let worker = Arc::new(self.catalog_poll_worker());
        worker.listen();
        let package = format!("/v1/packages/{}", &name[1..]);
        let passes = || {
            fake.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|path| **path == package)
                .count()
        };
        let lane = worker.clone();
        let task = tokio::spawn(async move { lane.run_signed_installs().await });
        let refusal_recorded = || {
            self.health
                .catalog
                .default_install_failures()
                .iter()
                .any(|failure| {
                    failure.name == name && failure.version == version && failure.code == expected
                })
        };
        until(
            "the lane did not record its first refusal",
            refusal_recorded,
        )
        .await;
        let attempts = passes();
        assert!(attempts > 0);
        advance_seconds(DEFAULTS_RETRY.as_secs() + 5).await;
        assert_eq!(
            passes(),
            attempts,
            "{expected} retried on the ordinary cadence"
        );
        assert!(refusal_recorded(), "the original refusal code was lost");

        let store = worker.store().unwrap();
        let registry = store
            .catalog_registry_for_scope("@cortexkit")
            .unwrap()
            .unwrap();
        fake.serve_signed_default_entries(3, &[(name, version)], Some(&registry));
        worker.defaults().await.unwrap();
        advance_seconds(DEFAULTS_SETTLE.as_secs() + 2).await;
        until(
            "the new list did not promptly retry the held install",
            || passes() > attempts,
        )
        .await;

        task.abort();
        task.await.unwrap_err();
        self.catalog_sql.wait().await;
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_signed_install_awaiting_approval_does_not_wake_itself() {
    let _clock = crate::fake_registry::hold_paused_clock();
    let (root, descriptor) = crate::tests::scratch_descriptor("signed-install-idle");
    let fake = FakeRegistry::start().await;
    let mut handler = ProjectsHandler::with_runtime("signed-install-idle".into(), clock);
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    let package = handler.load_github_default(&fake).await;
    let worker = Arc::new(handler.catalog_poll_worker());
    worker.listen();
    let passes = || {
        let calls = fake.calls.lock().unwrap();
        calls.iter().filter(|path| **path == package).count()
    };

    let lane = worker.clone();
    let task = tokio::spawn(async move { lane.run_signed_installs().await });
    until("the first pass did not record its refusal", || {
        let failures = handler.health.catalog.default_install_failures();
        failures
            .iter()
            .any(|failure| failure.code == "publisher_trust_required")
    })
    .await;
    assert_eq!(passes(), 1);
    advance_seconds(30).await;
    assert_eq!(passes(), 1, "the refused pass woke itself");

    // A newer signed list is a change from outside the pass.
    fake.serve_github_default(3);
    worker.defaults().await.unwrap();
    advance_seconds(2).await;
    until("a new signed list did not start a pass", || passes() == 2).await;
    advance_seconds(30).await;
    assert_eq!(passes(), 2, "the woken pass woke itself");

    // Only a person can approve the publisher, so neither the usual retry nor
    // another write to the catalog asks the registry about it again.
    worker.defaults_wake.notify_waiters();
    advance_seconds(75).await;
    assert_eq!(passes(), 2, "the refused install was retried for no reason");
    // A new certificate shows only at the registry, so ask again in the end.
    tokio::time::advance(WAITING_FOR_PERSON_RETRY).await;
    until("the refused install was never retried", || passes() == 3).await;

    task.abort();
    task.await.unwrap_err();
    handler.catalog_sql.wait().await;
    drop(worker);
    handler.store.lock().unwrap().take();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_signed_install_waits_for_catalog_watch_when_capability_is_missing() {
    use crate::fake_daemon::{DaemonSnapshot, FakeDaemon, WireDaemon};
    use crate::sessions::SubcProviderResolver;

    let _clock = crate::fake_registry::hold_paused_clock();
    let (root, descriptor) = crate::tests::scratch_descriptor("signed-install-capability");
    let fake = FakeRegistry::start().await;
    let mut handler = ProjectsHandler::with_runtime("signed-install-capability".into(), clock);
    let store = RegistryStore::open(&descriptor).unwrap();
    *handler.store.lock().unwrap() = Some(store.clone());
    fake.serve_mail_capability_default(false, false);
    crate::served_vectors::load_signed_install_fixture(&mut handler, &fake).await;

    let consumer = crate::catalog_agent::tests::fixture_consumer_for_kind(
        &store,
        crate::catalog_consumer::PERSONA,
    );
    let provider = |ready| {
        serde_json::json!({"module_id":"mail-test","state":"running","ready":ready,
            "roles":[],"control_ops":[],"capabilities":{"provides":["cap-mail-address/v1"],"requires":[]}})
    };
    consumer.listed.lock().unwrap().push(provider(false));
    handler.catalog_agent.consumers = consumer.clone();
    let daemon = FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![provider(false)]));
    let path = root.join("subc.json");
    let _wire = WireDaemon::start(daemon.clone(), &path).await;
    let resolver = Arc::new(SubcProviderResolver::from_args([
        "--subc".into(),
        path.into_os_string(),
    ]));
    let changes = resolver.catalog_changes().unwrap();
    handler.provider_resolver = resolver.clone();
    until("the daemon catalog watch did not connect", || {
        resolver.cache_health().watch_live
    })
    .await;

    // A preexisting failure lets the test observe the first pass finish
    // clearing it before advancing past its retry timers.
    let entry = store.pending_default_installs().unwrap().pop().unwrap();
    store
        .record_default_install_failures(&[Failure {
            name: entry.name.clone(),
            version: entry.version.clone(),
            code: "no_matching_version".into(),
            module_id: None,
        }])
        .unwrap();
    let worker = Arc::new(handler.catalog_poll_worker());
    worker.listen();
    let lane = worker.clone();
    let task = tokio::spawn(async move { lane.run_signed_installs().await });
    until("the first pass did not clear the old failure", || {
        store.default_install_failures().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        store.pending_default_installs().unwrap(),
        vec![entry.clone()]
    );
    let requests = fake.calls.lock().unwrap().len();
    advance_seconds(DEFAULTS_RETRY.as_secs() + 2).await;
    tokio::time::advance(WAITING_FOR_PERSON_RETRY).await;
    advance_seconds(2).await;
    assert_eq!(
        fake.calls.lock().unwrap().len(),
        requests,
        "retried with a quiet live watch"
    );

    consumer.listed.lock().unwrap()[0] = provider(true);
    daemon.restart(DaemonSnapshot::new(2, vec![], vec![provider(true)]));
    daemon.catalog_notice(Some(2));
    until(
        "the readiness notification did not reach the resolver",
        || *changes.borrow() == Some(2),
    )
    .await;
    advance_seconds(DEFAULTS_SETTLE.as_secs() + 2).await;
    until(
        "the signed install did not wake on catalog readiness",
        || store.catalog_install_selection().unwrap().pins.len() == 1,
    )
    .await;
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins[0].name, entry.name);
    assert_eq!(selection.pins[0].version, entry.version);
    assert!(store.pending_default_installs().unwrap().is_empty());
    assert!(store.default_install_failures().unwrap().is_empty());

    task.abort();
    task.await.unwrap_err();
    handler.catalog_sql.wait().await;
    resolver.stop().await;
    drop(worker);
    handler.store.lock().unwrap().take();
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
