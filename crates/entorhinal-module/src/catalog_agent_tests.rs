use super::*;
use crate::catalog_network::{Limits, RegistryClient};
use crate::catalog_trust::tests::{signed, vectors};
use crate::fake_cingulate::{Effect, FakeCingulate};
use crate::fake_registry::{FakeRegistry, Reply};
use crate::log_client::{LogTransport, TransportError};
use crate::tool_provider::tests::{
    error_code, module_result as result, tool_result, Fixture as Tools,
};
use async_trait::async_trait;
use entorhinal_core::catalog_agent::CatalogSpec;
use serde_json::Map;
use std::sync::atomic::{AtomicBool, Ordering};
use subc_client_rs::{CatalogList, SupervisorListResponse};

const NAME: &str = "@example/hello-skill";
const FLOW_NAME: &str = "@example/hello-flow";
const URL: &str = "https://registry.example.invalid";
fn consumer_role() -> Value {
    json!({"role":"internal_service","service_id":catalog_consumer::SERVICE,"transport":"bulk","agent_facing":false,"operations":["catalog_consumer.check","catalog_consumer.prefetch"]})
}
struct TestCapabilities;
#[path = "catalog_app_install/tests.rs"]
mod app_install;
#[path = "catalog_install_target_tests.rs"]
pub(crate) mod install_target;

pub(crate) async fn target_for_fleet_test(handler: &mut crate::ProjectsHandler) -> FakeRegistry {
    let registry = FakeRegistry::start().await;
    registry.serve_vectors();
    let status = script_free_package(&registry);
    let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[{"feed_seq":1,"record":status["record"],"signature":status["signature"]}]});
    for path in [
        "/v1/scopes/example/status",
        "/v1/scopes/example/status?after=1",
    ] {
        registry.serve(path, Reply::bytes(feed.to_string()));
    }
    install_target::serve_versions(
        &registry,
        "@example/plugin-test",
        &[("1.0.0", Some("=1.0.0"), 0), ("2.0.0", Some("=1.0.0"), 0)],
    );
    let store = handler.with_store(|store| Ok(store.clone())).unwrap();
    store
        .catalog_registry_add(
            URL,
            &["@example".into()],
            false,
            "test-registry-1",
            vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                .as_str()
                .unwrap(),
            100,
        )
        .unwrap();
    configure_fleet_target(handler, &registry);
    registry
}

pub(crate) fn configure_fleet_target(
    handler: &mut crate::ProjectsHandler,
    registry: &FakeRegistry,
) {
    let url = registry.url.clone();
    handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let mut trust = crate::catalog_trust::CatalogTrust::with_client(
            store,
            scope,
            RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
        )?;
        trust.clock = clock;
        Ok(trust)
    });
    handler.catalog_agent.consumers =
        install_target::fleet_consumers(&handler.with_store(|store| Ok(store.clone())).unwrap());
    handler.catalog_agent.capabilities = Arc::new(TestCapabilities);
}
impl LocalCapabilities for TestCapabilities {
    fn tokens(&self, _: &CatalogList) -> Vec<String> {
        vec!["cap/example.read@1".into()]
    }
}

fn script_free_package(registry: &FakeRegistry) -> Value {
    script_free_version(registry, "1.0.0")["status"].clone()
}
fn script_free_version(registry: &FakeRegistry, version: &str) -> Value {
    serve_script_free_skill(registry, NAME, version)
}

pub(crate) fn serve_script_free_skill(registry: &FakeRegistry, name: &str, version: &str) -> Value {
    use base64::Engine;
    let records = vectors("record");
    let package = &records["packages"]["skill"];
    let mut manifest: Value =
        serde_json::from_str(package["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["version"] = json!(version);
    manifest["body"]["scripts"] = json!([]);
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|f| f["path"] == "SKILL.md");
    let manifest_text = manifest.to_string();
    let original = base64::engine::general_purpose::STANDARD
        .decode(package["archive_base64"].as_str().unwrap())
        .unwrap();
    let mut archive = Vec::new();
    for (path, content) in [
        ("ck.json", manifest_text.as_str()),
        (
            "SKILL.md",
            package["members"][1]["content"].as_str().unwrap(),
        ),
    ] {
        let mut header = original[..512].to_vec();
        header[..100].fill(0);
        header[..path.len()].copy_from_slice(path.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", content.len()).as_bytes());
        header[148..156].fill(b' ');
        let sum: u32 = header.iter().map(|b| u32::from(*b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(content.as_bytes());
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.extend([0; 1024]);
    let mut record = records["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["record"]["name"] == NAME)
        .unwrap()["record"]
        .clone();
    record["archive_sha256"] = json!(entorhinal_catalog::sha256_hex(&archive));
    record["name"] = json!(name);
    record["version"] = json!(version);
    record["archive_bytes"] = json!(archive.len());
    record["manifest_sha256"] = json!(entorhinal_catalog::sha256_hex(manifest_text.as_bytes()));
    let record_doc = signed(record.clone(), &records["keys"]["trusted"]);
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["version"] = json!(version);
    status["archive_sha256"] = record["archive_sha256"].clone();
    let doc = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    let entry =
        json!({"version":version,"record":record,"signature":record_doc["signature"],"status":doc});
    let path = format!("/v1/packages/{}", &name[1..]);
    registry.serve(
        &path,
        Reply::bytes(json!({"name":name,"versions":[entry]}).to_string()),
    );
    registry.serve(
        &format!("{path}/{version}/ck.json"),
        Reply::bytes(manifest_text),
    );
    registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(archive),
    );
    entry
}

struct FakeConsumer {
    /// The store's folder, where the package files it checks live. A path,
    /// not a store handle, so the stand-in never keeps the store open.
    folder: std::path::PathBuf,
    check_reply: Mutex<Value>,
    ready: AtomicBool,
    /// When set, prefetch answers `{ready: false, refusals}` with these reasons.
    prefetch_refusals: Mutex<Option<Value>>,
    calls: Mutex<Vec<(String, Value)>>,
}
#[async_trait]
impl LogTransport for FakeConsumer {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params.clone()));
        for p in params["packages"].as_array().unwrap() {
            let digest = p["archive_sha256"].as_str().unwrap();
            let bytes = crate::catalog_blob::BlobStore::new(&self.folder)
                .unwrap()
                .read_chunk(digest, 0, 1048576)
                .unwrap();
            use base64::Engine;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(bytes["bytes"].as_str().unwrap())
                .unwrap();
            assert_eq!(
                entorhinal_catalog::sha256_hex(bytes),
                digest,
                "consumer verifies the actual archive"
            );
        }
        let result = match method {
            "catalog_consumer.check" => self.check_reply.lock().unwrap().clone(),
            "catalog_consumer.prefetch" => match &*self.prefetch_refusals.lock().unwrap() {
                Some(refusals) => json!({"ready":false,"refusals":refusals}),
                None => json!({"ready":self.ready.load(Ordering::SeqCst)}),
            },
            _ => panic!("unexpected consumer method {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}
pub(crate) struct FakeConsumers {
    consumer: Arc<FakeConsumer>,
    available: AtomicBool,
    ready: AtomicBool,
    capability: Mutex<String>,
    extra: Mutex<Option<Arc<FakeConsumer>>>,
    extra_capability: Mutex<String>,
    has_role: AtomicBool,
    cingulate_picks: AtomicBool,
}
pub(crate) fn fixture_consumers(store: &RegistryStore) -> Arc<FakeConsumers> {
    Arc::new(FakeConsumers {
        consumer: Arc::new(FakeConsumer {
            folder: store.store_folder().to_owned(),
            check_reply: Mutex::new(json!({"ok":true,"card_section":"Verified skill section"})),
            ready: AtomicBool::new(true),
            prefetch_refusals: Mutex::default(),
            calls: Mutex::default(),
        }),
        available: AtomicBool::new(true),
        ready: AtomicBool::new(true),
        capability: Mutex::new(catalog_consumer::SKILL.into()),
        extra: Mutex::default(),
        extra_capability: Mutex::new(catalog_consumer::SKILL.into()),
        has_role: AtomicBool::new(true),
        cingulate_picks: AtomicBool::new(false),
    })
}

pub(crate) fn fixture_consumer_for_kind(store: &RegistryStore, kind: &str) -> Arc<FakeConsumers> {
    let daemon = fixture_consumers(store);
    *daemon.capability.lock().unwrap() = kind.into();
    *daemon.consumer.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Computer install review","card_facts":{"computer_install":true}});
    daemon
}
#[async_trait]
impl ConsumerDiscovery for FakeConsumers {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        let mut configured = vec![
            json!({"module_id":crate::WRITER_MODULE,"enabled":true,"state":"running","live":true,"health":"ok"}),
        ];
        if self.extra.lock().unwrap().is_some() {
            configured.push(json!({"module_id":"zeta","enabled":true,"state":"running","live":true,"health":"ok"}));
        }
        Ok(crate::fake_daemon::DaemonSnapshot::new(1, configured, vec![]).supervisor)
    }
    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        let roles = if self.has_role.load(Ordering::SeqCst) {
            vec![consumer_role()]
        } else {
            vec![]
        };
        let mut modules = if self.available.load(Ordering::SeqCst) {
            vec![
                json!({"module_id":crate::WRITER_MODULE,"ready":self.ready.load(Ordering::SeqCst),"roles":roles,"control_ops":[],"capabilities":{"provides":[*self.capability.lock().unwrap()],"requires":[]}}),
            ]
        } else {
            vec![]
        };
        if self.extra.lock().unwrap().is_some() {
            modules.push(json!({"module_id":"zeta","ready":true,"roles":roles,"control_ops":[],"capabilities":{"provides":[*self.extra_capability.lock().unwrap()],"requires":[]}}));
        }
        if self.cingulate_picks.load(Ordering::SeqCst) {
            modules.push(json!({"module_id":"cingulate","ready":true,"roles":[],"control_ops":[],"capabilities":{"provides":[crate::consent::CARD_PICKS_CAPABILITY],"requires":[]}}));
        }
        Ok(crate::fake_daemon::DaemonSnapshot::new(1, vec![], modules).catalog)
    }
    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        if !self.has_role.load(Ordering::SeqCst) {
            return Err(TransportError::Refusal {
                code: "service_not_provided".into(),
                detail: Some(json!({"service_id":catalog_consumer::SERVICE})),
                message: None,
            });
        }
        if module == "zeta" {
            return Ok(self.extra.lock().unwrap().as_ref().unwrap().clone());
        }
        assert_eq!(module, crate::WRITER_MODULE);
        Ok(self.consumer.clone())
    }
}
struct Fixture {
    tools: Tools,
    registry: FakeRegistry,
    consumers: Arc<FakeConsumers>,
    cingulate: FakeCingulate,
}
fn clock() -> i64 {
    100
}
impl Fixture {
    async fn flow() -> Self {
        let f = Self::new().await;
        *f.consumers.capability.lock().unwrap() = catalog_consumer::FLOW.into();
        *f.consumers.consumer.check_reply.lock().unwrap() =
            json!({"ok":true,"card_section":"Verified flow section"});
        let status = vectors("status")["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["record"]["name"] == FLOW_NAME)
            .unwrap()
            .clone();
        let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[{"feed_seq":1,"record":status["record"],"signature":status["signature"]}]});
        for path in [
            "/v1/scopes/example/status",
            "/v1/scopes/example/status?after=1",
        ] {
            f.registry.serve(
                path,
                Reply {
                    headers: vec![("ETag".into(), "\"flow-1\"".into())],
                    ..Reply::bytes(feed.to_string())
                },
            );
        }
        f
    }
    async fn prepare_flow(&self, key: &str) -> Value {
        let mut spec = self.spec(key);
        spec["spec"]["package"] = json!(FLOW_NAME);
        self.prepare_spec(spec).await
    }
    async fn new() -> Self {
        let mut tools = Tools::new();
        crate::agent_requests::apply_for_test(
            &tools.handler,
            json!({"agent_requests":"ask_allow_always"}),
        )
        .await;
        tools.handler.clock = clock;
        tools.admit(Some(&tools.stamp(0)));
        let store = tools.handler.with_store(|s| Ok(s.clone())).unwrap();
        let registry = FakeRegistry::start().await;
        registry.serve_vectors();
        let status = script_free_package(&registry);
        let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[{"feed_seq":1,"record":status["record"],"signature":status["signature"]}]});
        registry.serve("/v1/scopes/example/status", Reply::bytes(feed.to_string()));
        registry.serve(
            "/v1/scopes/example/status?after=1",
            Reply::bytes(feed.to_string()),
        );
        store
            .catalog_registry_add(
                URL,
                &["@example".into()],
                false,
                "test-registry-1",
                vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                    .as_str()
                    .unwrap(),
                100,
            )
            .unwrap();
        let url = registry.url.clone();
        tools.handler.catalog_agent.sources = Arc::new(move |store, scope| {
            let mut trust = crate::catalog_trust::CatalogTrust::with_client(
                store,
                scope,
                RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
            )?;
            trust.clock = clock;
            Ok(trust)
        });
        let consumers = fixture_consumers(&store);
        tools.handler.catalog_agent.consumers = consumers.clone();
        tools.handler.catalog_agent.capabilities = Arc::new(TestCapabilities);
        let cingulate = FakeCingulate::new();
        cingulate.set_now(100);
        tools.handler.consent_connector = Arc::new(cingulate.clone());
        Self {
            tools,
            registry,
            consumers,
            cingulate,
        }
    }
    fn store(&self) -> RegistryStore {
        self.tools.handler.with_store(|s| Ok(s.clone())).unwrap()
    }
    fn spec(&self, key: &str) -> Value {
        json!({"spec":{"operation":"install","target":{"agent_id":self.tools.agents[0]},"package":NAME,"range":"^1.0.0"},"request_key":key})
    }
    async fn prepare(&self, key: &str) -> Value {
        self.prepare_spec(self.spec(key)).await
    }
    async fn prepare_spec(&self, spec: Value) -> Value {
        let caller = spec["spec"]["target"]["agent_id"].as_str().unwrap();
        // Distinct fixture keys let store/consent tests hold multiple plans for
        // the same package and exercise upgrades and arbitrary resolver ranges.
        let id = format!(
            "plan:{}",
            entorhinal_catalog::sha256_hex(
                serde_json::to_vec(&json!([caller, spec["request_key"]])).unwrap()
            )
        );
        let store = self.store();
        let plan = install_tool::create_or_read_plan(
            &store,
            &id,
            caller,
            spec["spec"]["operation"].as_str().unwrap(),
            serde_json::from_value::<CatalogSpec>(json!({
                "package":spec["spec"]["package"], "range":spec["spec"]["range"]
            }))
            .unwrap(),
            clock(),
        )
        .unwrap();
        if plan.state == "pending" {
            let mut completion = self.tools.handler.catalog_agent.start(
                std::sync::Arc::downgrade(&self.tools.handler.store),
                plan,
                clock,
            );
            let _ = completion.changed().await;
        }
        let plan = store.catalog_plan(&id, caller).unwrap();
        let mut value = serde_json::to_value(&plan).unwrap();
        if plan.state == "ready" {
            let detail = store.catalog_prepared(&id, caller).unwrap();
            value["closure"] = json!(detail.packages);
            value["moves"] = detail.moves;
        }
        value
    }
    async fn install(&self, plan: &Value) -> subc_client_rs::HandlerOutcome {
        let stamp = self.tools.stamp(0);
        match Box::pin(self.tools.handler.install_catalog_plan(
            &self.tools.agents[0],
            &stamp,
            plan["plan_id"].as_str().unwrap(),
            Instant::now() + std::time::Duration::from_secs(110),
        ))
        .await
        {
            Ok(body) => subc_client_rs::HandlerOutcome::Response(body),
            Err(error) => error.into_outcome(),
        }
    }
    async fn install_package(&self, package: &str) -> subc_client_rs::HandlerOutcome {
        self.tools
            .call("catalog_install", json!({"package":package}))
            .await
    }
    fn prepared_detail(&self, plan: &Value) -> PreparedPlan {
        self.store()
            .catalog_prepared(plan["plan_id"].as_str().unwrap(), &self.tools.agents[0])
            .unwrap()
    }
    fn generations(&self) -> Vec<Value> {
        self.store()
            .catalog_agent_generations(&self.tools.agents[0])
            .unwrap()
            .iter()
            .map(generation_reply)
            .collect()
    }
    async fn op(
        &self,
        principal: subc_protocol::Principal,
        method: &str,
        params: Value,
    ) -> subc_client_rs::HandlerOutcome {
        let key = (133, 1);
        self.tools
            .handler
            .route_admissions()
            .insert(key, crate::RouteAdmission::from_bind(Some(principal), None));
        self.tools
            .handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                key,
            )
            .await
    }
    fn grant(&self) {
        self.grant_for(
            entorhinal_core::catalog_grants::Operation::Install,
            &self.tools.agents[0],
            vec!["cap/example.read@1".into()],
        );
    }
    fn grant_for(
        &self,
        operation: entorhinal_core::catalog_grants::Operation,
        agent: &str,
        ceiling: Vec<String>,
    ) {
        let record = vectors("record");
        self.store()
            .insert_publisher_grant(
                &entorhinal_core::catalog_grants::PublisherGrant {
                    id: "test-grant".into(),
                    publisher_fingerprint: record["keys"]["trusted"]["fingerprint"]
                        .as_str()
                        .unwrap()
                        .into(),
                    operation,
                    placement_agent_id: agent.into(),
                    ceiling,
                    card_ref: Some("prior-card".into()),
                    granted_at_ms: 1,
                    revoked_at_ms: None,
                },
                &json!("test"),
            )
            .unwrap();
    }
}

fn kind_slot_pin(
    name: &str,
    version: &str,
    kind: entorhinal_catalog::Kind,
    root: bool,
) -> entorhinal_core::catalog_agent::CatalogPin {
    entorhinal_core::catalog_agent::CatalogPin {
        name: name.into(),
        version: version.into(),
        kind,
        role: None,
        manifest_sha256: "11".repeat(32),
        archive_sha256: "22".repeat(32),
        publisher_fingerprint: "33".repeat(32),
        root,
        range: root.then(|| "^1.0.0".into()),
    }
}

pub(crate) fn removal_fixture_pin(
    store: &RegistryStore,
    name: &str,
    version: &str,
    root: bool,
    dependencies: &[&str],
) -> entorhinal_core::catalog_agent::CatalogPin {
    let records = vectors("record");
    let mut manifest: Value = serde_json::from_str(
        records["packages"]["skill"]["manifest_text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    manifest["name"] = json!(name);
    manifest["version"] = json!(version);
    manifest["body"]["scripts"] = json!([]);
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| file["path"] == "SKILL.md");
    manifest["requires"]["packages"] = json!(dependencies
        .iter()
        .map(|&name| (name, "^1.0.0"))
        .collect::<BTreeMap<_, _>>());
    let blobs = crate::catalog_blob::BlobStore::new(store.store_folder()).unwrap();
    let archive_bytes = format!("fixture archive for {name} {version}");
    entorhinal_core::catalog_agent::CatalogPin {
        manifest_sha256: blobs.publish(manifest.to_string().as_bytes()).unwrap(),
        archive_sha256: blobs.publish(archive_bytes.as_bytes()).unwrap(),
        publisher_fingerprint: records["keys"]["trusted"]["fingerprint"]
            .as_str()
            .unwrap()
            .into(),
        ..kind_slot_pin(name, version, entorhinal_catalog::Kind::Skill, root)
    }
}

#[derive(Default)]
struct RemovalConfirmation {
    prompts: Mutex<Vec<String>>,
    change_pins: Option<(
        RegistryStore,
        entorhinal_core::catalog_agent::PinWriteRequest,
    )>,
    decline: bool,
}

#[async_trait]
impl crate::agent_ops::OperatorConfirmer for RemovalConfirmation {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), crate::agent_ops::OperatorConfirmError> {
        self.prompts.lock().unwrap().push(summary.into());
        if self.decline {
            return Err(crate::agent_ops::OperatorConfirmError::Declined);
        }
        if let Some((store, change)) = &self.change_pins {
            store
                .with_principal("direct")
                .catalog_set_pins(change.clone(), 20)
                .unwrap();
        }
        Ok(())
    }
}

#[tokio::test]
async fn catalog_agent_remove_keeps_exact_retained_pins_and_requires_presence() {
    use entorhinal_core::catalog_agent::PinWriteRequest;
    let mut f = Fixture::new().await;
    let confirmer = Arc::new(RemovalConfirmation::default());
    f.tools.handler.operator_confirmer = confirmer.clone();
    let store = f.store();
    let agent = &f.tools.agents[0];
    let root_a = "@example/a-skill";
    let root_b = "@example/b-skill";
    let shared = "@example/shared-skill";
    let unused = "@example/unused-skill";
    let pin =
        |name, version, root, deps: &[&str]| removal_fixture_pin(&store, name, version, root, deps);
    let kept = vec![
        pin(root_b, "1.2.3", true, &[shared]),
        pin(shared, "1.1.1", false, &[]),
    ];
    let mut pins = kept.clone();
    pins.extend([
        pin(root_a, "1.0.0", true, &[shared, unused]),
        pin(unused, "1.4.0", false, &[]),
    ]);
    store
        .with_principal("direct")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: agent.clone(),
                pins,
                request_key: None,
            },
            10,
        )
        .unwrap();
    f.grant();
    let grants = json!(store.publisher_grants().unwrap());
    let query = |package| json!({"agent_id":agent,"package":package});
    let forbid = Principal::Reserved {
        module_id: crate::WRITER_MODULE.into(),
    };
    assert_eq!(
        error_code(f.op(forbid.clone(), REMOVE_PREVIEW, query(root_a)).await),
        "caller_forbidden"
    );
    let required = f.op(Principal::Direct, REMOVE_PREVIEW, query(shared)).await;
    assert!(
        matches!(required, subc_client_rs::HandlerOutcome::ErrorWithDetail { code, detail, .. }
        if code == "package_required" && detail == json!({"required_by":[root_a,root_b]}))
    );
    assert_eq!(
        error_code(
            f.op(
                Principal::Direct,
                REMOVE_PREVIEW,
                query("@example/absent-skill")
            )
            .await
        ),
        "package_not_installed"
    );
    let preview = result(f.op(Principal::Direct, REMOVE_PREVIEW, query(root_a)).await);
    assert_eq!(
        preview["drops"],
        json!([{"name":root_a,"version":"1.0.0"},{"name":unused,"version":"1.4.0"}])
    );
    let request = json!({"agent_id":agent,"package":root_a,"digest":preview["digest"],"request_key":"remove-a"});
    assert_eq!(
        error_code(f.op(forbid, REMOVE, request.clone()).await),
        "caller_forbidden"
    );
    assert!(confirmer.prompts.lock().unwrap().is_empty());
    let decline = Arc::new(RemovalConfirmation {
        decline: true,
        ..Default::default()
    });
    f.tools.handler.operator_confirmer = decline.clone();
    let refused = f.op(Principal::Direct, REMOVE, request.clone()).await;
    assert!(!matches!(
        refused,
        subc_client_rs::HandlerOutcome::Response(_)
    ));
    assert_eq!(decline.prompts.lock().unwrap().len(), 1);
    assert_eq!(store.catalog_pins(agent).unwrap().len(), 4);
    assert!(store.catalog_agent_generations(agent).unwrap().is_empty());
    f.tools.handler.operator_confirmer = confirmer.clone();
    let removed = result(f.op(Principal::Direct, REMOVE, request.clone()).await);
    assert_eq!(
        result(f.op(Principal::Direct, REMOVE, request).await),
        removed
    );
    let prompts = confirmer.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("@example/unused-skill 1.4.0"));
    drop(prompts);
    assert_eq!(store.catalog_pins(agent).unwrap(), kept);
    assert_eq!(json!(store.publisher_grants().unwrap()), grants);
    let id = removed["generation_id"].as_str().unwrap();
    let g = store.catalog_generation(id, agent).unwrap();
    assert_eq!(g.closure, kept);
    assert_eq!(g.state, "ready");
    assert_eq!(g.installed_by.as_deref(), Some("person"));
    assert_eq!(
        store.catalog_plan(&g.plan_id, agent).unwrap().operation,
        "remove"
    );
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "catalog_consumer.prefetch");
    assert_eq!(
        calls[0].1["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [root_b, shared]
    );
}

#[tokio::test]
async fn catalog_agent_remove_revalidates_under_the_write_lock_after_presence() {
    use entorhinal_core::catalog_agent::PinWriteRequest;
    let mut f = Fixture::new().await;
    let store = f.store();
    let agent = f.tools.agents[0].clone();
    let before = removal_fixture_pin(&store, NAME, "1.0.0", true, &[]);
    let installed = |pin| PinWriteRequest {
        agent_id: agent.clone(),
        pins: vec![pin],
        request_key: None,
    };
    store
        .with_principal("direct")
        .catalog_set_pins(installed(before), 10)
        .unwrap();
    let latest = removal_fixture_pin(&store, NAME, "1.2.0", true, &[]);
    let change = installed(latest.clone());
    let confirmer = Arc::new(RemovalConfirmation {
        change_pins: Some((store.clone(), change)),
        ..Default::default()
    });
    f.tools.handler.operator_confirmer = confirmer.clone();
    let query = json!({"agent_id":agent,"package":NAME});
    let preview = result(f.op(Principal::Direct, REMOVE_PREVIEW, query.clone()).await);
    let mut request = query;
    request["digest"] = preview["digest"].clone();
    request["request_key"] = json!("stale-remove");
    let mut stale_before_prompt = request.clone();
    stale_before_prompt["digest"] = json!("00".repeat(32));
    assert_eq!(
        error_code(f.op(Principal::Direct, REMOVE, stale_before_prompt).await),
        "operator_approval_stale"
    );
    assert!(confirmer.prompts.lock().unwrap().is_empty());
    assert_eq!(
        error_code(f.op(Principal::Direct, REMOVE, request).await),
        "operator_approval_stale"
    );
    assert_eq!(confirmer.prompts.lock().unwrap().len(), 1);
    assert_eq!(store.catalog_pins(&agent).unwrap(), [latest]);
    assert!(store.catalog_agent_generations(&agent).unwrap().is_empty());
}

#[test]
fn catalog_agent_remove_card_lists_drops_without_grants_picks_or_facts() {
    use entorhinal_core::agent::consent::{ConsentRequest, RequestIdentity, RequestState};
    let row = ConsentRequest {
        identity: RequestIdentity {
            agent_id: "ag-test".into(),
            tool: "catalog_install".into(),
            request_key: "remove-plan".into(),
        },
        args_digest: "args".into(),
        scope_ref: "scope".into(),
        scope_epoch: 1,
        created_at_ms: 100,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    };
    let card = crate::consent::render_card(
        &row,
        &crate::consent::CardContext {
            caller_label: "Example Alfonso".into(),
            target_kind: "catalog_plan".into(),
            target_label: "remove-plan".into(),
            target_scope: json!({"operation":"remove","target":{"drops":[
                {"name":"@example/hello-skill","version":"1.0.0"},
                {"name":"@example/unused-skill","version":"1.2.3"}
            ]}}),
            approves_folder: false,
            policy: Default::default(),
        },
    )
    .unwrap();
    assert_eq!(
        card["title"],
        "Remove @example/hello-skill 1.0.0 from Example Alfonso"
    );
    assert_eq!(card["prompt"], "Remove @example/hello-skill 1.0.0 from Example Alfonso. Also removes unused dependencies: @example/unused-skill 1.2.3");
    assert_eq!(
        card["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["approve_once", "deny"]
    );
    for field in ["facts", "card_picks", "picks_digest"] {
        assert!(card.get(field).is_none());
    }
}

#[test]
fn catalog_prepare_kind_slot_rejects_second_memory_profile_and_persona_roots() {
    use entorhinal_catalog::Kind;
    use entorhinal_core::catalog_agent::kind_slot_conflict;

    for (kind, held, requested) in [
        (
            Kind::MemoryProfile,
            "@example/held-profile",
            "@example/requested-profile",
        ),
        (
            Kind::Persona,
            "@example/held-persona",
            "@example/requested-persona",
        ),
    ] {
        let conflict = kind_slot_conflict(
            &[
                kind_slot_pin(held, "1.0.0", kind, true),
                kind_slot_pin(requested, "1.0.0", kind, true),
            ],
            requested,
        )
        .unwrap();
        assert_eq!(conflict.kind, kind);
        assert_eq!(conflict.held, held);
        assert_eq!(conflict.requested, requested);
        let refusal = kind_slot_error(conflict);
        assert_eq!(refusal.code, "kind_slot_taken");
        assert!(refusal.message.contains("swap isn't available yet"));
        assert_eq!(
            refusal.detail.unwrap(),
            json!({"kind":kind,"held":held,"requested":requested})
        );
    }

    let profile = kind_slot_pin("@example/profile", "1.0.0", Kind::MemoryProfile, true);
    let persona = kind_slot_pin("@example/persona", "1.0.0", Kind::Persona, true);
    assert!(kind_slot_conflict(&[profile.clone(), persona], "@example/persona").is_none());

    let same_root_upgrade = kind_slot_pin("@example/profile", "2.0.0", Kind::MemoryProfile, true);
    assert!(
        kind_slot_conflict(&[profile.clone(), same_root_upgrade], "@example/profile").is_none()
    );

    let dependency = kind_slot_pin(
        "@example/profile-dependency",
        "1.0.0",
        Kind::MemoryProfile,
        false,
    );
    assert!(kind_slot_conflict(
        &[
            profile,
            dependency,
            kind_slot_pin("@example/requested-skill", "1.0.0", Kind::Skill, true),
        ],
        "@example/requested-skill"
    )
    .is_none());
}

#[tokio::test]
async fn catalog_install_tool_reply_excludes_large_consumer_sections() {
    use cortexkit_role_tool_provider::result::{
        legacy_model_visible_bytes, MAX_MODEL_VISIBLE_BYTES,
    };
    let f = Fixture::new().await;
    // The section fits the consent card but would exceed the tool reply limit.
    let section = "é".repeat(35_000);
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({"ok":true,"card_section":section});
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = tool_result(f.install_package(NAME).await);
    assert_eq!(reply["state"], "installed");
    assert!(legacy_model_visible_bytes(&reply) <= MAX_MODEL_VISIBLE_BYTES - 16_384);
    assert!(!reply.to_string().contains(&section));
    let card = f
        .cingulate
        .calls()
        .into_iter()
        .find(|c| c.method == "consent.request")
        .unwrap()
        .params;
    assert_eq!(card["facts"][0]["value"], section);
}

fn card_proof_case(name: &str) -> Value {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/card-proof.json"
    ))
    .unwrap();
    vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap()
        .clone()
}

#[tokio::test]
async fn catalog_card_proof_check_vectors_sizes_and_restart() {
    let f = Fixture::flow().await;
    let accepted = card_proof_case("card_facts_pass_through");
    *f.consumers.consumer.check_reply.lock().unwrap() = accepted["reply"].clone();
    let plan = f.prepare_flow("facts-pass-through").await;
    assert_eq!(plan["state"] == "ready", accepted["expect"]["ok"]);
    drop(f.tools.handler.store.lock().unwrap().take());
    *f.tools.handler.store.lock().unwrap() =
        Some(RegistryStore::open(&f.tools.descriptor).unwrap());
    let detail = f
        .store()
        .catalog_prepared(plan["plan_id"].as_str().unwrap(), &f.tools.agents[0])
        .unwrap();
    assert_eq!(
        detail.checks[0].card_section,
        accepted["reply"]["card_section"]
    );
    assert_eq!(
        json!(detail.checks[0].card_facts),
        accepted["reply"]["card_facts"]
    );
    assert_eq!(
        detail.checks[0].card_facts.as_ref().unwrap()["version"].as_i64(),
        Some(3)
    );

    let check = |facts: Value| json!({"ok":true,"card_section":"Review flow","card_facts":facts});
    let oversized = card_proof_case("card_facts_over_16_kib");
    for (key, reply, code, field) in [
        (
            "over-vector",
            oversized["reply"].clone(),
            oversized["expect"]["code"].as_str().unwrap(),
            oversized["expect"]["field"].as_str().unwrap(),
        ),
        (
            "16385-bytes",
            check(json!({"p":"é".repeat(8188) + "x"})),
            "card_facts_too_large",
            "card_facts",
        ),
        (
            "not-object",
            check(json!([])),
            "consumer_contract_violation",
            "card_facts",
        ),
        (
            "explicit-null",
            check(Value::Null),
            "consumer_contract_violation",
            "card_facts",
        ),
    ] {
        if matches!(key, "16385-bytes" | "over-vector") {
            assert_eq!(
                entorhinal_catalog::jcs::to_string(&reply["card_facts"])
                    .unwrap()
                    .len(),
                16_385
            );
        }
        *f.consumers.consumer.check_reply.lock().unwrap() = reply;
        let failed = f.prepare_flow(key).await;
        assert_eq!(failed["state"], "failed", "{failed}");
        assert_eq!(failed["refusal"]["code"], code);
        assert_eq!(failed["refusal"]["detail"]["field"], field);
        assert_eq!(error_code(f.install(&failed).await), "plan_failed");
    }
    // Canonical JSON drops the fractional zero on 1.0; the value fits even though
    // serializing the consumer object as received would exceed the limit.
    let boundary = check(json!({"n":1.0,"p":"é".repeat(8185)}));
    assert_eq!(
        entorhinal_catalog::jcs::to_string(&boundary["card_facts"])
            .unwrap()
            .len(),
        16_384
    );
    assert!(boundary["card_facts"].to_string().len() > 16_384);
    *f.consumers.consumer.check_reply.lock().unwrap() = boundary;
    assert_eq!(f.prepare_flow("16384-bytes").await["state"], "ready");
    let at_limit = card_proof_case("card_facts_at_16_kib");
    assert_eq!(
        entorhinal_catalog::jcs::to_string(&at_limit["reply"]["card_facts"])
            .unwrap()
            .len(),
        16_384
    );
    *f.consumers.consumer.check_reply.lock().unwrap() = at_limit["reply"].clone();
    assert_eq!(f.prepare_flow("at-limit-vector").await["state"], "ready");
    assert_eq!(f.cingulate.card_count(), 0);
}

async fn record_proof_reply(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    module: &str,
    method: &str,
    params: Value,
) -> Value {
    let reply = crate::tool_provider::tests::response_body(
        f.op(crate::tests::reserved(module), method, params.clone())
            .await,
    );
    let decoded: Value = serde_json::from_slice(&reply).unwrap();
    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":\"response\",\"reply_bytes\":{}}}",
        json!(case),
        json!(json!({"method":method,"params":params}).to_string()),
        json!(String::from_utf8(reply).unwrap())
    ));
    decoded["result"].clone()
}

fn assert_card_status_vector(case: &str, actual: Value) {
    let mut expected = card_proof_case(case)["reply"].clone();
    if let Some(subject) = expected.get_mut("subject") {
        // The loopback registry signs @example/hello-flow, not the package
        // named in the protocol vector. The consumer facts are unmodified.
        *subject = json!({"name":FLOW_NAME,"version":"1.0.0"});
    }
    assert_eq!(actual, expected, "{case}");
}

fn use_proof_fixture_agent(f: &mut Fixture) {
    let id = "agent_0000000000000002";
    let conn = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    crate::served_vectors::seed_agent(&conn, id, "Catalog proof assistant", None, false, false);
    f.tools.agents[0] = id.into();
    f.tools.admit(Some(&f.tools.stamp(0)));
}

fn card_picks_case(name: &str) -> Value {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/card-picks.json"
    ))
    .unwrap();
    vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap_or_else(|| panic!("missing pick vector {name}"))
        .clone()
}

fn enable_card_picks(f: &Fixture) {
    f.consumers.cingulate_picks.store(true, Ordering::SeqCst);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
}

#[test]
fn catalog_card_picks_empty_optional_section_is_explicit() {
    use entorhinal_core::{
        agent::consent::{RecordedPicks, RecordedSettlement},
        catalog_agent::CardPicks,
    };

    let vector = card_picks_case("approve_answer_empty_optional_section");
    let picks = CardPicks::from_check(&vector["served_card"]["card_picks"]).unwrap();
    let digest = vector["request"]["picks_digest"].as_str().unwrap();
    assert_eq!(picks.picks_digest, digest);
    let mut answer = RecordedSettlement {
        state: "answered".into(),
        choice: Some("approve_once".into()),
        elicitation_id: "el_1".into(),
        settled_at_ms: 100,
        picks: Some(Box::new(RecordedPicks {
            picks_digest: Some(digest.into()),
            presence: Some("verified".into()),
            selections: Some(vector["request"]["selections"].clone()),
        })),
    };
    assert_eq!(
        picks.verify(&answer).unwrap(),
        &vector["request"]["selections"]
    );
    answer
        .picks
        .as_mut()
        .unwrap()
        .selections
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("digest");
    assert!(
        matches!(picks.verify(&answer), Err(entorhinal_core::RegistryError::Domain {code, detail: Some(detail), .. }) if code == "pick_invalid" && detail == json!({"section":"digest"}))
    );
}

#[tokio::test]
async fn catalog_card_picks_bound_refusals_file_no_card() {
    let f = Fixture::flow().await;
    let check = card_picks_case("check_answer_with_picks")["reply"].clone();
    let mut cases: Vec<(&str, Value)> = [
        "card_picks_too_many_sections",
        "card_picks_too_many_options",
    ]
    .into_iter()
    .map(|case| (case, card_picks_case(case)["reply"].clone()))
    .collect();
    for (name, field) in [("label-utf8-bytes", "label"), ("reads-utf8-bytes", "reads")] {
        let mut reply = check.clone();
        reply["card_picks"]["sections"][0][field] = json!("é".repeat(101));
        cases.push((name, reply));
    }
    let mut reply = check.clone();
    reply["card_picks"]["sections"][0]["options"][0]["label"] = json!("é".repeat(101));
    cases.push(("option-label-utf8-bytes", reply));
    let mut reply = check.clone();
    reply["card_picks"]["sections"][0]["options"][0]["id"] = json!("x".repeat(262_144));
    cases.push(("compact-json-bytes", reply));
    for (name, reply) in cases {
        *f.consumers.consumer.check_reply.lock().unwrap() = reply;
        let failed = f.prepare_flow(name).await;
        assert_eq!(failed["state"], "failed", "{name}: {failed}");
        assert_eq!(failed["refusal"]["code"], "card_picks_too_large", "{name}");
        assert_eq!(failed["refusal"]["detail"]["field"], "card_picks", "{name}");
        assert_eq!(error_code(f.install(&failed).await), "plan_failed");
    }
    assert!(f.cingulate.calls().is_empty());
}

#[tokio::test]
async fn catalog_card_picks_cannot_use_an_old_cingulate_or_bypass_the_card_with_a_grant() {
    let f = Fixture::new().await;
    f.grant();
    enable_card_picks(&f);
    f.consumers.cingulate_picks.store(false, Ordering::SeqCst);
    let plan = f.prepare("unsupported-picks").await;
    assert_eq!(plan["closure"][0]["trust"], "trusted");
    assert_eq!(
        error_code(f.install(&plan).await),
        "consent_picks_unsupported"
    );
    assert!(f.cingulate.calls().is_empty());
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    f.consumers.cingulate_picks.store(true, Ordering::SeqCst);
    let plan = f.prepare("supported-picks").await;
    assert_eq!(error_code(f.install(&plan).await), "consent_pending");
    assert_eq!(f.cingulate.card_count(), 1);
}

fn record_picks_sample(records: &mut Vec<String>, name: &str, value: Value) {
    let mut record = value;
    record["case"] = json!(name);
    records.push(serde_json::to_string_pretty(&record).unwrap());
}

async fn record_unapproved_pick_status(
    f: &Fixture,
    records: &mut Vec<String>,
    card_id: &str,
    state: &str,
    digest: &str,
) {
    use crate::catalog_card_status::METHOD;

    let request = json!({"card_id":card_id});
    let mut status = record_proof_reply(
        f,
        records,
        &format!("prefrontal_{state}"),
        "prefrontal",
        METHOD,
        request.clone(),
    )
    .await;
    assert_eq!(status["state"], state);
    assert!(status.get("selections").is_none());
    assert_eq!(status["picks_digest"], digest, "{state}");
    status.as_object_mut().unwrap().remove("picks_digest");
    assert_eq!(
        result(f.op(crate::tests::reserved("basal"), METHOD, request).await),
        status,
        "{state}: Basal must not see the picks digest",
    );
}

#[tokio::test]
async fn catalog_card_picks_served_vectors_match_published_files() {
    use crate::catalog_card_status::METHOD;
    use crate::served_vectors::{published_file, refusal};
    use crate::tool_provider::tests::response_body;

    let mut f = Fixture::flow().await;
    use_proof_fixture_agent(&mut f);
    enable_card_picks(&f);
    let served = card_picks_case("served_card")["reply"].clone();
    let approved_status = card_picks_case("card_status_approved")["reply"].clone();
    let approved = card_picks_case("approve_answer")["request"].clone();
    let digest = served["picks_digest"].as_str().unwrap();
    let time = approved_status["answered_at_ms"].as_i64().unwrap();
    f.cingulate.set_now(time);

    let mut records = Vec::new();
    let mut unapproved = Vec::new();
    for (i, name) in [
        "pick_invalid_unknown_id",
        "pick_invalid_duplicate_id",
        "pick_invalid_too_many_picks",
        "pick_invalid_missing_required_section",
        "unknown_section",
        "card_changed",
        "presence_required",
    ]
    .into_iter()
    .enumerate()
    {
        let plan = f.prepare_flow(name).await;
        assert_eq!(error_code(f.install(&plan).await), "consent_pending");
        let id = format!("el_{}", i + 1);
        let mut settlement = f.cingulate.record(&id);
        settlement["state"] = json!("answered");
        settlement["answered_choice_id"] = json!("approve_once");
        settlement["answered_at_ms"] = json!(time);
        settlement["presence"] = json!("verified");
        settlement["selections"] = approved["selections"].clone();
        let (code, detail) = match name {
            "presence_required" => {
                settlement.as_object_mut().unwrap().remove("presence");
                ("presence_required", Value::Null)
            }
            "card_changed" => {
                settlement["picks_digest"] =
                    card_picks_case(name)["served_card"]["picks_digest"].clone();
                assert_ne!(settlement["picks_digest"], digest);
                ("card_changed", Value::Null)
            }
            "unknown_section" => {
                settlement["selections"]["extra"] = json!([]);
                ("pick_invalid", json!({"section":"extra"}))
            }
            _ => {
                let case = card_picks_case(name);
                settlement["selections"] = case["request"]["selections"].clone();
                assert_eq!(case["expect"]["code"], "pick_invalid");
                ("pick_invalid", case["expect"]["detail"].clone())
            }
        };
        // A forged requester record bypasses the fake's answer validator so the
        // test exercises Entorhinal's own authorization check.
        f.cingulate
            .script("consent.get", Effect::Record(settlement.clone()));
        let refused = refusal(f.install(&plan).await);
        assert_eq!(refused["code"], code, "{name}: {refused}");
        assert_eq!(refused["detail"], detail, "{name}");
        assert_eq!(refusal(f.install(&plan).await), refused);
        assert!(f
            .store()
            .catalog_pins(&f.tools.agents[0])
            .unwrap()
            .is_empty());
        for module in ["prefrontal", "basal"] {
            let status = result(
                f.op(
                    crate::tests::reserved(module),
                    METHOD,
                    json!({"card_id":id}),
                )
                .await,
            );
            assert_ne!(status["state"], "approved");
            assert!(status.get("selections").is_none());
        }
        if name == "card_changed" {
            record_unapproved_pick_status(&f, &mut unapproved, &id, "expired", digest).await;
        }
        if matches!(name, "pick_invalid_unknown_id" | "presence_required") {
            record_picks_sample(
                &mut records,
                code,
                json!({"settlement":settlement,"outcome":"refusal","refusal":refused}),
            );
        }
    }

    let plan = f.prepare_flow("picks-decline").await;
    f.cingulate.script("consent.await", Effect::Answer("deny"));
    assert_eq!(error_code(f.install(&plan).await), "consent_declined");
    let declined_id = format!("el_{}", f.cingulate.card_count());
    record_unapproved_pick_status(&f, &mut unapproved, &declined_id, "declined", digest).await;

    let plan = f.prepare_flow("picks-approve").await;
    assert_eq!(error_code(f.install(&plan).await), "consent_pending");
    let card_id = format!("el_{}", f.cingulate.card_count());
    record_unapproved_pick_status(&f, &mut unapproved, &card_id, "pending", digest).await;
    let card = f
        .cingulate
        .calls()
        .into_iter()
        .rev()
        .find(|call| call.method == "consent.request")
        .unwrap()
        .params;
    assert_eq!(card["card_picks"], served["card_picks"]);
    assert_eq!(card["picks_digest"], digest);
    assert_eq!(card["require_presence"], true);
    assert!(card
        .pointer("/scope/target/target/prepared/checks/0/picks")
        .is_none());
    record_picks_sample(
        &mut records,
        "card_request",
        json!({"method":"consent.request","params":card}),
    );

    let ids = &approved["selections"];
    assert_eq!(
        f.cingulate.answer_picks(&card_id, digest, ids, false),
        Err("elicitation_presence_required")
    );
    f.cingulate
        .answer_picks(&card_id, digest, ids, true)
        .unwrap();
    let settlement = f.cingulate.record(&card_id);
    assert_eq!(settlement["selections"], *ids);
    assert_eq!(settlement["presence"], "verified");
    let reply = response_body(f.install(&plan).await);
    record_picks_sample(
        &mut records,
        "approved",
        json!({"settlement":settlement,"outcome":"response","reply_bytes":String::from_utf8(reply).unwrap()}),
    );
    assert_eq!(f.store().catalog_pins(&f.tools.agents[0]).unwrap().len(), 1);
    drop(f.tools.handler.store.lock().unwrap().take());
    *f.tools.handler.store.lock().unwrap() =
        Some(RegistryStore::open(&f.tools.descriptor).unwrap());

    let mut expected = approved_status;
    expected["subject"] = json!({"name":FLOW_NAME,"version":"1.0.0"});
    let stored_digest = f
        .store()
        .catalog_install_card(&card_id)
        .unwrap()
        .unwrap()
        .picks
        .unwrap()
        .1
        .picks_digest;
    assert_eq!(stored_digest, digest);
    for module in ["prefrontal", "basal"] {
        let mut status = record_proof_reply(
            &f,
            &mut records,
            module,
            module,
            METHOD,
            json!({"card_id":card_id}),
        )
        .await;
        if module == "prefrontal" {
            assert_eq!(status["picks_digest"], stored_digest);
            // The vendored Prefrontal reply still predates picks_digest.
            status.as_object_mut().unwrap().remove("picks_digest");
        }
        assert_eq!(status, expected, "{module}");
        expected.as_object_mut().unwrap().remove("selections");
    }
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert!(calls
        .iter()
        .any(|(method, _)| method == "catalog_consumer.prefetch"));
    assert!(calls
        .iter()
        .all(|(_, params)| params["agent_id"] == f.tools.agents[0]));
    records.extend(unapproved);
    published_file("catalog-card-picks-v1", "records.json", records);
}

#[tokio::test]
async fn catalog_card_proof_served_vectors_match_published_files() {
    use crate::catalog_card_status::METHOD;
    use crate::served_vectors::published_file;

    let mut f = Fixture::flow().await;
    use_proof_fixture_agent(&mut f);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_proof_case("card_facts_pass_through")["reply"].clone();
    let answer_at = card_proof_case("card_status_approved")["reply"]["answered_at_ms"]
        .as_i64()
        .unwrap();
    f.cingulate
        .set_now(answer_at - crate::consent::CARD_LIFETIME_MS);
    let pending = f.prepare_flow("proof-pending").await;
    assert_eq!(error_code(f.install(&pending).await), "consent_pending");
    let mut records = Vec::new();
    let pending_id = json!({"card_id":"el_1"});
    let reply = record_proof_reply(
        &f,
        &mut records,
        "pending",
        "basal",
        METHOD,
        pending_id.clone(),
    )
    .await;
    assert_card_status_vector("card_status_pending", reply);

    f.cingulate.set_now(answer_at);
    assert_eq!(error_code(f.install(&pending).await), "consent_expired");
    let reply = result(
        f.op(crate::tests::reserved("basal"), METHOD, pending_id)
            .await,
    );
    assert_card_status_vector("card_status_expired", reply);

    let declined = f.prepare_flow("proof-declined").await;
    f.cingulate.script("consent.await", Effect::Answer("deny"));
    assert_eq!(error_code(f.install(&declined).await), "consent_declined");
    let reply = record_proof_reply(
        &f,
        &mut records,
        "declined",
        "basal",
        METHOD,
        json!({"card_id":"el_2"}),
    )
    .await;
    assert_card_status_vector("card_status_declined", reply);

    let approved = f.prepare_flow("proof-approved").await;
    f.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    tool_result(f.install(&approved).await);
    assert_eq!(f.cingulate.card_count(), 3);
    let generation_before = f.store().generation().unwrap();
    let consent_calls_before = f.cingulate.calls().len();
    drop(f.tools.handler.store.lock().unwrap().take());
    *f.tools.handler.store.lock().unwrap() =
        Some(RegistryStore::open(&f.tools.descriptor).unwrap());
    let approved_id = json!({"card_id":"el_3"});
    let reply = record_proof_reply(
        &f,
        &mut records,
        "approved_with_facts",
        "basal",
        METHOD,
        approved_id.clone(),
    )
    .await;
    assert_card_status_vector("card_status_approved", reply);
    let reply = record_proof_reply(
        &f,
        &mut records,
        "unknown",
        "basal",
        METHOD,
        json!({"card_id":"another-computer-card"}),
    )
    .await;
    assert_card_status_vector("card_status_unknown", reply);
    assert_eq!(f.store().generation().unwrap(), generation_before);
    assert_eq!(f.cingulate.calls().len(), consent_calls_before);
    let prefrontal = result(
        f.op(
            crate::tests::reserved("prefrontal"),
            METHOD,
            approved_id.clone(),
        )
        .await,
    );
    assert_card_status_vector("card_status_approved", prefrontal);
    assert_eq!(
        result(
            f.op(
                crate::tests::reserved("basal-ganglia"),
                METHOD,
                approved_id.clone()
            )
            .await
        ),
        json!({"state":"unknown"})
    );
    assert_eq!(
        error_code(
            f.op(
                crate::tests::reserved("basal"),
                METHOD,
                json!({"card_id":3})
            )
            .await
        ),
        "invalid_params"
    );
    published_file("catalog-card-status-v1", "records.json", records);

    let mut provenance = Vec::new();
    let reply = record_proof_reply(
        &f,
        &mut provenance,
        "agent_request",
        "prefrontal",
        AGENT_GENERATION,
        json!({"agent_id":f.tools.agents[0]}),
    )
    .await;
    assert_eq!(reply["ready"][0]["card_id"], approved_id["card_id"]);
    assert_eq!(reply["ready"][0]["installed_by"], "agent_request");
    for pin in reply["ready"][0]["closure"].as_array().unwrap() {
        assert!(pin.get("card_id").is_none());
        assert!(pin.get("installed_by").is_none());
    }

    let mut granted = Fixture::new().await;
    use_proof_fixture_agent(&mut granted);
    granted.grant();
    let plan = granted.prepare("proof-grant").await;
    tool_result(granted.install(&plan).await);
    assert_eq!(granted.cingulate.card_count(), 0);
    let reply = record_proof_reply(
        &granted,
        &mut provenance,
        "grant",
        "prefrontal",
        AGENT_GENERATION,
        json!({"agent_id":granted.tools.agents[0]}),
    )
    .await;
    assert_eq!(reply["ready"][0]["installed_by"], "grant");
    assert!(reply["ready"][0].get("card_id").is_none());
    published_file(
        "catalog-generation-v1",
        "install-provenance.json",
        provenance,
    );
}

#[tokio::test]
async fn catalog_flow_prepare_install_generation_ack_and_blocking_status() {
    for state in ["revoked", "tombstoned"] {
        let f = Fixture::flow().await;
        let plan = f.prepare_flow("flow").await;
        assert_eq!(plan["state"], "ready", "{plan}");
        assert_eq!(plan["closure"][0]["kind"], "flow");
        f.cingulate
            .script("consent.await", Effect::Answer("approve_once"));
        let installed = tool_result(f.install(&plan).await);
        let id = &installed["generation_id"];
        let agent = &f.tools.agents[0];
        let card = f
            .cingulate
            .calls()
            .into_iter()
            .find(|c| c.method == "consent.request")
            .unwrap()
            .params;
        assert_eq!(card["facts"][0]["label"], "Flows (prefrontal)");
        assert_eq!(card["facts"][0]["value"], "Verified flow section");
        let read = result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                AGENT_GENERATION,
                json!({"agent_id":agent}),
            )
            .await,
        );
        assert_eq!(read["ready"][0]["closure"][0]["kind"], "flow");
        let ack = json!({"agent_id":agent,"generation_id":id});
        let active = result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                ack.clone(),
            )
            .await,
        );
        assert_eq!(active["generation"]["state"], "active");
        let calls = f.consumers.consumer.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "catalog_consumer.check");
        assert_eq!(calls[0].1["packages"][0]["kind"], "flow");
        assert_eq!(calls[1].0, "catalog_consumer.prefetch");
        drop(calls);
        let mut status = vectors("status")["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["record"]["name"] == FLOW_NAME)
            .unwrap()["record"]
            .clone();
        status["state"] = json!(state);
        status["sequence"] = json!(2);
        status["reason"] = json!("registry security notice");
        status["compromise_from"] = if state == "revoked" {
            status["published_at"].clone()
        } else {
            Value::Null
        };
        let doc = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
        let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":2,"records":[{"feed_seq":2,"record":doc["record"],"signature":doc["signature"]}]});
        f.registry.serve(
            "/v1/scopes/example/status?after=1",
            Reply::bytes(feed.to_string()),
        );
        let mut trust = (f.tools.handler.catalog_agent.sources)(f.store(), "@example").unwrap();
        refresh(&mut trust).await.unwrap();
        let read = result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                AGENT_GENERATION,
                json!({"agent_id":agent}),
            )
            .await,
        );
        assert_eq!(read["active"]["state"], "degraded");
        assert_eq!(read["active"]["error"]["code"], format!("pinned_{state}"));
        assert_eq!(
            error_code(
                f.op(
                    crate::tests::reserved(crate::WRITER_MODULE),
                    ACK_ACTIVATION,
                    ack
                )
                .await
            ),
            "activation_blocked"
        );
    }
}

#[tokio::test]
async fn catalog_flow_prepare_names_missing_consumer() {
    let f = Fixture::flow().await;
    *f.consumers.capability.lock().unwrap() = catalog_consumer::SKILL.into();
    let plan = f.prepare_flow("missing-flow").await;
    assert_eq!(plan["state"], "failed");
    assert_eq!(plan["refusal"]["code"], "consumer_unavailable");
    assert_eq!(plan["refusal"]["detail"]["module_id"], crate::WRITER_MODULE);
    assert!(plan["refusal"]["detail"]["reason"]
        .as_str()
        .unwrap()
        .contains("Flow"));
}

#[tokio::test]
async fn catalog_module_flow_reaches_consumer_check_before_any_card() {
    use base64::Engine;
    let f = Fixture::flow().await;
    let records = vectors("record");
    let package = &records["packages"]["flow_module"];
    let record = records["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["record"]["name"] == "@example/hello-module-flow")
        .unwrap();
    let mut status = vectors("status")["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["record"]["name"] == FLOW_NAME)
        .unwrap()["record"]
        .clone();
    status["name"] = record["record"]["name"].clone();
    status["archive_sha256"] = record["record"]["archive_sha256"].clone();
    let doc = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    f.registry.serve("/v1/packages/example/hello-module-flow",Reply::bytes(json!({"name":record["record"]["name"],"versions":[{"version":"1.0.0","record":record["record"],"signature":record["signature"],"status":doc}]}).to_string()));
    f.registry.serve(
        "/v1/packages/example/hello-module-flow/1.0.0/ck.json",
        Reply::bytes(package["manifest_text"].as_str().unwrap()),
    );
    f.registry.serve(
        &format!(
            "/v1/archives/{}",
            package["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(
            base64::engine::general_purpose::STANDARD
                .decode(package["archive_base64"].as_str().unwrap())
                .unwrap(),
        ),
    );
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({"ok":false,"refusals":[{"package":"@example/hello-module-flow","version":"1.0.0","code":"engine_not_supported","message":"This consumer serves script flows only"}]});
    let mut spec = f.spec("module-flow");
    spec["spec"]["package"] = json!("@example/hello-module-flow");
    let plan = f.prepare_spec(spec).await;
    assert_eq!(plan["state"], "failed");
    assert_eq!(plan["refusal"]["code"], "consumer_refused", "{plan}");
    assert_eq!(
        plan["refusal"]["detail"]["refusals"][0]["code"],
        "engine_not_supported"
    );
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "catalog_consumer.check");
    assert_eq!(calls[0].1["packages"][0]["kind"], "flow");
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_flow_fresh_stale_context_generation_and_ack() {
    let f = Fixture::flow().await;
    f.grant();
    let plan = f.prepare_flow("stale-flow").await;
    assert_eq!(plan["closure"][0]["has_scripts"], true);
    f.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    let installed = tool_result(f.install(&plan).await);
    assert_eq!(
        f.cingulate.card_count(),
        1,
        "flow scripts cannot bypass consent with a publisher grant"
    );
    let agent = &f.tools.agents[0];
    let id = installed["generation_id"].as_str().unwrap();
    let store = f.store();
    assert!(
        generation_reply(&store.catalog_generation(id, agent).unwrap())
            .get("pinned_status")
            .is_none()
    );
    stage_context_active_flow(&store, agent, id);
    let fresh = store.context_session(agent, "freshness").unwrap();
    assert_eq!(
        fresh["pins"][0]["status"],
        json!({"state":"available","blocked":false})
    );
    store.catalog_advance_freshness(900_100).unwrap();
    let stale = generation_reply(&store.catalog_generation(id, agent).unwrap());
    assert_eq!(stale["state"], "ready");
    assert_eq!(stale["pinned_status"][0]["state"], "available");
    assert_eq!(stale["pinned_status"][0]["stale_since_ms"], 900_100);
    let context = store.context_session(agent, "freshness").unwrap();
    assert_eq!(
        context["pins"][0]["status"],
        json!({"state":"available","blocked":false,"stale_since_ms":900_100})
    );
    let ack = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":agent,"generation_id":id}),
        )
        .await,
    );
    assert_eq!(ack["generation"]["state"], "active");
    f.registry.serve(
        "/v1/scopes/example/status?after=1",
        Reply {
            status: 304,
            ..Reply::bytes("")
        },
    );
    let mut trust = (f.tools.handler.catalog_agent.sources)(store.clone(), "@example").unwrap();
    trust.clock = || 1_000_000;
    refresh(&mut trust).await.unwrap();
    assert!(
        generation_reply(&store.catalog_generation(id, agent).unwrap())
            .get("pinned_status")
            .is_none()
    );
    store.catalog_advance_freshness(1_899_999).unwrap();
    assert!(
        generation_reply(&store.catalog_generation(id, agent).unwrap())
            .get("pinned_status")
            .is_none()
    );
    store.catalog_advance_freshness(1_900_000).unwrap();
    assert_eq!(
        generation_reply(&store.catalog_generation(id, agent).unwrap())["pinned_status"][0]
            ["stale_since_ms"],
        1_900_000
    );
}

pub(crate) fn stage_context_active_flow(store: &RegistryStore, agent: &str, generation: &str) {
    let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
    db.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins,publisher_facts)
        SELECT 'fleet-flow','install','active',closure,pin_digest,created_at_ms,?1,publisher_facts
        FROM catalog_generation WHERE generation_id=?2",rusqlite::params![json!({"pins":[],"dependency_of":{},"requires":{}}).to_string(),generation]).unwrap();
    db.execute("INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation)
        SELECT name,'agent',?1,'basal','auto','legacy' FROM catalog_pin WHERE agent_id=?1 AND kind='flow'",[agent]).unwrap();
}

#[tokio::test]
async fn catalog_install_tool_card_writes_target_and_consumers_ack_active() {
    let f = Fixture::new().await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let installed = tool_result(f.install_package(NAME).await);
    assert_eq!(installed["state"], "installed");
    assert!(installed["generation"].is_number());
    assert_eq!(f.cingulate.card_count(), 1);
    let card = f
        .cingulate
        .calls()
        .into_iter()
        .find(|c| c.method == "consent.request")
        .unwrap()
        .params;
    assert_eq!(card["facts"][0]["value"], "Verified skill section");
    assert_eq!(card["facts"][0]["label"], "Skills (prefrontal)");
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(selection.pins.len(), 1);
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert_eq!(
        selection.pins[0].archive_sha256,
        card["scope"]["target"]["target"]["prepared"]["packages"][0]["archive_sha256"]
    );
    let generation = "generation:install:tool";
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok(generation.into()), clock())
        .await
        .unwrap());
    let read = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            crate::catalog_install_target::GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(read["ready"][0]["generation_id"], generation);
    assert_eq!(
        read["ready"][0]["closure"][0]["installed_by"],
        "agent_request"
    );
    assert_eq!(read["ready"][0]["closure"][0]["card_id"], "el_1");
    assert_eq!(read["ready"][0]["pin_digest"], selection.digest().unwrap());
    let ack = json!({"target":"install","generation":generation});
    let active = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            ack.clone(),
        )
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    assert_eq!(
        result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                ack
            )
            .await
        ),
        active
    );
    assert!(f.store().verify().unwrap().ok);
}

/// A catalog install card can stay pending for minutes. The install must hold
/// no store handle while it waits: once the module closes its store, the file
/// is free for another writer to open, and the abandoned install writes no pin.
#[tokio::test]
async fn catalog_install_tool_card_wait_holds_no_store_handle() {
    let f = Fixture::new().await;
    f.cingulate.script("consent.await", Effect::Hang);
    let mut install = Box::pin(f.install_package(NAME));
    loop {
        tokio::select! {
            _ = &mut install => panic!("the install must wait for its card"),
            _ = tokio::task::yield_now() => {
                if f.cingulate.calls().iter().any(|c| c.method == "consent.await") { break; }
            }
        }
    }
    drop(f.tools.handler.store.lock().unwrap().take());
    let reopened = RegistryStore::open(&f.tools.descriptor)
        .expect("a pending consent card must not hold the store open");
    assert!(reopened
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
    drop(reopened);
    drop(install);
    assert_eq!(f.cingulate.card_count(), 1);
}

#[tokio::test]
async fn catalog_install_tool_served_vectors_resume_the_same_plan_and_card() {
    use crate::served_vectors::published_file;
    use std::time::Duration;
    use subc_client_rs::HandlerOutcome;

    let mut f = Fixture::new().await;
    use_proof_fixture_agent(&mut f);
    let requested = json!({"package":NAME,"version":"1.0.0"});
    let mut samples = Vec::new();
    let mut record =
        |case, arguments: &Value, outcome| {
            let HandlerOutcome::Response(reply) = outcome else {
                panic!("expected a response for {case}")
            };
            samples.push(format!("  {}", json!({
            "case":case,
            "request_bytes":json!({"name":"catalog_install","arguments":arguments}).to_string(),
            "outcome":"response",
            "reply_bytes":String::from_utf8(reply.clone()).unwrap(),
        })));
            tool_result(HandlerOutcome::Response(reply))
        };

    let path = "/v1/packages/example/hello-skill/1.0.0/ck.json";
    let response = f.registry.replies.lock().unwrap()[path].clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    f.registry.serve(
        path,
        Reply {
            release: Some(release.clone()),
            entered: Some(entered.clone()),
            ..response.clone()
        },
    );

    let stamp = f.tools.stamp(0);
    let admission =
        RouteAdmission::from_bind(Some(crate::tests::reserved("prefrontal")), Some(&stamp));
    let mut first = Box::pin(f.tools.handler.execute_catalog_install(
        requested.as_object().unwrap(),
        admission,
        Instant::now() + Duration::from_secs(3),
    ));
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut first => panic!("install returned before preparation reached the registry"),
    }
    let reply = record(
        "preparing",
        &requested,
        HandlerOutcome::Response(first.await.unwrap()),
    );
    assert_eq!(
        reply,
        json!({"state":"preparing","package":NAME,"version":"1.0.0"})
    );
    assert_eq!(f.cingulate.card_count(), 0);

    let awaiting = Arc::new(tokio::sync::Notify::new());
    f.cingulate
        .script("consent.await", Effect::SignalAndHang(awaiting.clone()));
    let mut resumed = Box::pin(f.tools.call("catalog_install", requested.clone()));
    f.registry.serve(path, response);
    release.notify_one();
    tokio::select! {
        _ = awaiting.notified() => {},
        outcome = &mut resumed => panic!("install returned before the consent wait: {outcome:?}"),
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(110_001)).await;
    let reply = record("waiting_for_approval", &requested, resumed.await);
    tokio::time::resume();
    assert_eq!(
        reply,
        json!({"state":"waiting_for_approval","card_id":"el_1"})
    );
    assert_eq!(f.cingulate.card_count(), 1);
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = record(
        "installed",
        &requested,
        f.tools.call("catalog_install", requested.clone()).await,
    );
    let selection = f.store().catalog_install_selection().unwrap();
    let saved = &selection.pins[0];
    assert_eq!(saved.card_id.as_deref(), Some("el_1"));
    assert_eq!(reply["state"], "installed");
    assert_eq!(
        record(
            "already",
            &requested,
            f.tools.call("catalog_install", requested.clone()).await
        ),
        json!({"installed":true,"already":true})
    );
    assert_eq!(f.cingulate.card_count(), 1);

    assert_eq!(
        f.cingulate
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        1
    );

    // Omitted version also matches the fixed fleet version, without a new card.
    let latest = json!({"package":NAME});
    let reply = record(
        "already_latest",
        &latest,
        f.tools.call("catalog_install", latest.clone()).await,
    );
    assert_eq!(reply, json!({"installed":true,"already":true}));
    assert_eq!(f.cingulate.card_count(), 1);
    let unavailable = json!({"package":NAME,"version":"1.2.0"});
    assert_eq!(
        error_code(f.tools.call("catalog_install", unavailable).await),
        "pin_conflict"
    );
    assert_eq!(f.cingulate.card_count(), 1);
    published_file("catalog-hire-v1", "catalog-install-tool.json", samples);
}

#[tokio::test]
async fn catalog_covered_install_no_card_and_retry_once() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("covered").await;
    assert_eq!(plan["state"], "ready", "{plan}");
    let before = f.store().generation().unwrap();
    let installed = tool_result(f.install(&plan).await);
    let after = f.store().generation().unwrap();
    assert!(after > before);
    assert_eq!(tool_result(f.install(&plan).await), installed);
    assert_eq!(f.store().generation().unwrap(), after);
    assert_eq!(
        f.store()
            .catalog_agent_generations(&f.tools.agents[0])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_install_replacement_needs_upgrade_authority() {
    let f = Fixture::new().await;
    f.grant();
    let first = f.prepare("initial-version").await;
    tool_result(f.install(&first).await);
    let old = script_free_version(&f.registry, "1.0.0");
    let new = script_free_version(&f.registry, "1.1.0");
    f.registry.serve(
        "/v1/packages/example/hello-skill",
        Reply::bytes(json!({"name":NAME,"versions":[old,new]}).to_string()),
    );
    let replacement = f.prepare("replacement-as-install").await;
    assert_eq!(replacement["state"], "ready", "{replacement}");
    assert_eq!(replacement["closure"][0]["version"], "1.1.0");
    let mut commit = forged_commit(&f, &replacement);
    commit.authorization = entorhinal_core::agent::consent::Authorization::PublisherGrants {
        ids: vec!["test-grant".into()],
    };
    let error = f
        .store()
        .with_principal("agent")
        .with_consent_commit(commit)
        .catalog_install(replacement["plan_id"].as_str().unwrap(), 100)
        .unwrap_err();
    assert_eq!(HandlerError::from(error).code, "plan_stale");
    assert_eq!(
        f.store().catalog_pins(&f.tools.agents[0]).unwrap()[0].version,
        "1.0.0"
    );

    assert_eq!(replacement["closure"][0]["trust"], "first_contact");
    let store = f.store();
    let plan = store
        .catalog_plan(replacement["plan_id"].as_str().unwrap(), &f.tools.agents[0])
        .unwrap();
    let card = preview_card(&store, &plan, &f.prepared_detail(&replacement)).unwrap();
    drop(store);
    assert!(!card["options"]
        .as_array()
        .unwrap()
        .iter()
        .any(|o| o["id"] == "approve_always_publisher"));
    let mut explicit = f.spec("explicit-upgrade");
    explicit["spec"]["operation"] = json!("upgrade");
    let upgrade = f.prepare_spec(explicit).await;
    assert_eq!(upgrade["state"], "ready", "{upgrade}");
    assert_eq!(upgrade["closure"][0]["trust"], "first_contact");
    let mut commit = forged_commit(&f, &upgrade);
    commit.authorization = entorhinal_core::agent::consent::Authorization::PublisherGrants {
        ids: vec!["test-grant".into()],
    };
    let error = f
        .store()
        .with_principal("agent")
        .with_consent_commit(commit)
        .catalog_install(upgrade["plan_id"].as_str().unwrap(), 100)
        .unwrap_err();
    assert_eq!(HandlerError::from(error).code, "plan_stale");
    f.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    tool_result(f.install(&replacement).await);
    assert_eq!(
        f.cingulate.card_count(),
        1,
        "a replacement must not use an install-only grant"
    );
    assert_eq!(
        f.store().catalog_pins(&f.tools.agents[0]).unwrap()[0].version,
        "1.1.0"
    );
}

#[tokio::test]
async fn catalog_prepare_isolates_failed_versions_and_names_last_refusal() {
    for healthy in [true, false] {
        let f = Fixture::new().await;
        let good = script_free_version(&f.registry, "1.0.0");
        let mut bad = script_free_version(&f.registry, "1.1.0");
        bad["signature"] = json!("00".repeat(64));
        let versions = if healthy { vec![bad, good] } else { vec![bad] };
        f.registry.serve(
            "/v1/packages/example/hello-skill",
            Reply::bytes(json!({"name":NAME,"versions":versions}).to_string()),
        );
        let plan = f.prepare("isolate-version").await;
        if healthy {
            assert_eq!(
                plan["state"], "ready",
                "a failed version must not poison healthy candidates: {plan}"
            );
            assert_eq!(plan["closure"][0]["version"], "1.0.0");
        } else {
            assert_eq!(plan["state"], "failed");
            assert_eq!(plan["refusal"]["code"], "signature_invalid");
            assert_eq!(plan["refusal"]["detail"]["name"], NAME);
            assert_eq!(plan["refusal"]["detail"]["version"], "1.1.0");
        }
        assert!(!f
            .registry
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.contains("/1.1.0/ck.json")));
    }
}

#[tokio::test]
async fn catalog_prepare_status_refusals_are_isolated_and_named() {
    for state in ["tombstoned", "revoked"] {
        for healthy in [true, false] {
            let f = Fixture::new().await;
            let good = script_free_version(&f.registry, "1.0.0");
            let mut blocked = script_free_version(&f.registry, "1.1.0");
            let mut status = blocked["status"]["record"].clone();
            status["state"] = json!(state);
            status["reason"] = json!("version excluded by registry");
            status["compromise_from"] = if state == "revoked" {
                status["published_at"].clone()
            } else {
                Value::Null
            };
            blocked["status"] =
                signed(status, &vectors("statements")["keys"]["registry_status"][0]);
            let blocked_archive = blocked["record"]["archive_sha256"]
                .as_str()
                .unwrap()
                .to_string();
            let mut invalid = script_free_version(&f.registry, "1.2.0");
            invalid["signature"] = json!("00".repeat(64));
            let versions = if healthy {
                vec![invalid, blocked, good]
            } else {
                vec![invalid, blocked]
            };
            f.registry.serve(
                "/v1/packages/example/hello-skill",
                Reply::bytes(json!({"name":NAME,"versions":versions}).to_string()),
            );
            let plan = f.prepare("status-isolation").await;
            if healthy {
                assert_eq!(plan["state"], "ready", "{state}: {plan}");
                assert_eq!(plan["closure"][0]["version"], "1.0.0");
            } else {
                assert_eq!(plan["state"], "failed");
                assert_eq!(plan["refusal"]["code"], format!("version_{state}"));
                assert_eq!(plan["refusal"]["detail"]["name"], NAME);
                assert_eq!(plan["refusal"]["detail"]["version"], "1.1.0");
                assert_eq!(
                    plan["refusal"]["detail"]["reason"],
                    "version excluded by registry"
                );
            }
            let calls = f.registry.calls.lock().unwrap();
            assert!(
                !calls.iter().any(
                    |path| path.ends_with("/1.1.0/ck.json") || path.ends_with(&blocked_archive)
                ),
                "status-ineligible bytes were requested: {calls:?}"
            );
        }
    }
}

#[tokio::test]
async fn catalog_trust_label_requires_placement_operation_and_ceiling() {
    use entorhinal_core::catalog_grants::Operation;
    for missing in ["placement", "operation", "ceiling", "none"] {
        let f = Fixture::new().await;
        f.grant_for(
            if missing == "operation" {
                Operation::Upgrade
            } else {
                Operation::Install
            },
            &f.tools.agents[usize::from(missing == "placement")],
            if missing == "ceiling" {
                vec![]
            } else {
                vec!["cap/example.read@1".into()]
            },
        );
        let plan = f.prepare("label").await;
        assert_eq!(plan["state"], "ready", "{plan}");
        assert_eq!(
            plan["closure"][0]["trust"],
            if missing == "none" {
                "trusted"
            } else {
                "first_contact"
            },
            "{missing}"
        );
    }
}

#[tokio::test]
async fn agent_requests_catalog_ask_with_check_ignores_publisher_grant() {
    let f = Fixture::new().await;
    f.grant();
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"ask_with_check"}),
    )
    .await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = tool_result(f.install_package(NAME).await);
    let card = agent_requests_install_card(&f);
    assert_eq!(card["require_presence"], true);
    assert_eq!(card["options"].as_array().unwrap().len(), 2);
    let grants = f.store().publisher_grants().unwrap();
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].id, "test-grant");
    assert_eq!(grants[0].card_ref.as_deref(), Some("prior-card"));
    assert!(grants[0].revoked_at_ms.is_none());
    assert_agent_requests_install_audit(&f, &reply, "card").await;
}

fn agent_requests_install_card(f: &Fixture) -> Value {
    f.cingulate
        .calls()
        .into_iter()
        .rfind(|call| call.method == "consent.request")
        .unwrap()
        .params
}

async fn assert_agent_requests_install_audit(f: &Fixture, reply: &Value, kind: &str) {
    let audit = result(
        f.op(
            subc_protocol::Principal::Direct,
            crate::permissions::AUDIT,
            json!({}),
        )
        .await,
    );
    let row = &audit["rows"][0];
    assert_eq!(row["agent_id"], f.tools.agents[0]);
    assert_eq!(row["action"], "catalog_install");
    assert_eq!(row["authorization"]["kind"], kind);
    if let Some(generation) = reply.get("generation_id") {
        assert_eq!(&row["outcome"]["generation_id"], generation);
    } else {
        assert_eq!(row["outcome"]["result"]["generation"], reply["generation"]);
    }
}

#[tokio::test]
async fn catalog_always_publisher_then_covers_next_install() {
    let f = Fixture::new().await;
    let plan = f.prepare("always").await;
    f.cingulate
        .script("consent.await", Effect::Answer("approve_always_publisher"));
    let first = tool_result(f.install(&plan).await);
    let card = agent_requests_install_card(&f);
    assert!(card.get("require_presence").is_none());
    assert_eq!(card["options"][1]["id"], "approve_always_publisher");
    assert_agent_requests_install_audit(&f, &first, "card").await;
    let grants = f.store().publisher_grants().unwrap();
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].placement_agent_id, f.tools.agents[0]);
    assert_eq!(
        grants[0].operation,
        entorhinal_core::catalog_grants::Operation::Install
    );
    assert_eq!(grants[0].ceiling, vec!["cap/example.read@1"]);
    let second = f.prepare("second").await;
    assert_eq!(second["state"], "ready", "{second}");
    let second = tool_result(f.install(&second).await);
    assert_agent_requests_install_audit(&f, &second, "publisher_grants").await;
    assert_eq!(f.cingulate.card_count(), 1);
    assert_eq!(
        f.store()
            .catalog_agent_generations(&f.tools.agents[0])
            .unwrap()
            .len(),
        2
    );
}

async fn first_party_ready_plan(f: &Fixture, source: &Value, package: &str) -> Value {
    let mut detail = f.prepared_detail(source);
    // Keep real fixture archives and consumer checks, but simulate a
    // root-certified, script-free package so only the consumer section can
    // require a consent card. The test registry has no root key and its flow has a script.
    for package in &mut detail.packages {
        package.root_certified = true;
        package.has_scripts = false;
    }
    let actor = &f.tools.agents[0];
    let id = install_tool::plan_id(actor, package, None);
    let store = f.store();
    install_tool::create_or_read_plan(
        &store,
        &id,
        actor,
        "install",
        CatalogSpec {
            package: package.into(),
            range: "*".into(),
        },
        clock(),
    )
    .unwrap();
    store.catalog_save_prepared(&id, actor, &detail).unwrap();
    store
        .catalog_plan_ready(
            &id,
            actor,
            detail.packages.into_iter().map(|p| p.pin).collect(),
            clock(),
        )
        .unwrap();
    json!({"plan_id":id})
}

#[tokio::test]
async fn legacy_agent_requests_catalog_no_question_skips_only_when_no_choice_is_required() {
    let f = Fixture::new().await;
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    let source = f.prepare("first-party-skill").await;
    let plan = first_party_ready_plan(&f, &source, NAME).await;
    let reply = tool_result(f.install(&plan).await);
    assert!(f.cingulate.calls().is_empty());
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert_agent_requests_install_audit(&f, &reply, "agent_requests_no_question").await;

    let flow = Fixture::flow().await;
    crate::agent_requests::apply_for_test(
        &flow.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    let source = flow.prepare_flow("first-party-flow").await;
    let plan = first_party_ready_plan(&flow, &source, FLOW_NAME).await;
    flow.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    let reply = tool_result(flow.install(&plan).await);
    let card = agent_requests_install_card(&flow);
    assert_eq!(card["facts"][0]["value"], "Verified flow section");
    assert_eq!(card["options"].as_array().unwrap().len(), 2);
    assert_agent_requests_install_audit(&flow, &reply, "card").await;
}

#[tokio::test]
async fn agent_requests_catalog_no_question_still_checks_untrusted_publishers() {
    let f = Fixture::new().await;
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = tool_result(f.install_package(NAME).await);
    let card = agent_requests_install_card(&f);
    assert_eq!(card["require_presence"], true);
    assert_eq!(
        card["options"][0]["label"],
        "Trust this publisher for this install"
    );
    assert_eq!(card["options"].as_array().unwrap().len(), 2);
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert_agent_requests_install_audit(&f, &reply, "card").await;
}

#[tokio::test]
async fn catalog_stale_base_pins_before_and_after_card() {
    let f = Fixture::new().await;
    let plan = f.prepare("stale").await;
    assert_eq!(plan["state"], "ready", "{plan}");
    // Another approved plan can change pins while this plan awaits user approval.
    f.cingulate.script("consent.await", Effect::FailBefore);
    assert_eq!(error_code(f.install(&plan).await), "consent_pending");
    let pins = vec![serde_json::from_value(
        plan["closure"][0]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(k, _)| {
                !["trust", "capabilities", "has_scripts", "root_certified"].contains(&k.as_str())
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Map<_, _>>()
            .into(),
    )
    .unwrap()];
    f.store()
        .with_principal("test")
        .catalog_set_pins(
            entorhinal_core::catalog_agent::PinWriteRequest {
                agent_id: f.tools.agents[0].clone(),
                pins,
                request_key: None,
            },
            101,
        )
        .unwrap();
    f.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    assert_eq!(error_code(f.install(&plan).await), "plan_stale");
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert_eq!(f.cingulate.card_count(), 1);
    assert_eq!(error_code(f.install(&plan).await), "plan_stale");
}

#[tokio::test]
async fn catalog_status_change_after_readiness_is_stale() {
    let f = Fixture::new().await;
    let plan = f.prepare("status-stale").await;
    let statuses = f.store().catalog_statuses(URL).unwrap();
    let mut changed: Value = serde_json::from_str(&statuses[0].canonical).unwrap();
    changed["sequence"] = json!(2);
    changed["state"] = json!("withdrawn");
    changed["changed_at"] = json!("2026-10-15T10:00:00Z");
    changed["reason"] = json!("Publisher withdrew this version");
    let doc = signed(
        changed,
        &vectors("statements")["keys"]["registry_status"][0],
    );
    f.registry.serve("/v1/scopes/example/status?after=1",Reply::bytes(json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":2,"records":[{"feed_seq":2,"record":doc["record"],"signature":doc["signature"]}]}).to_string()));
    let mut trust = (f.tools.handler.catalog_agent.sources)(f.store(), "@example").unwrap();
    let refreshed = trust.apply_scope_feed().await.unwrap();
    assert!(
        refreshed.results.iter().all(|(_, r)| r.is_ok()),
        "{refreshed:?}"
    );
    assert_eq!(error_code(f.install(&plan).await), "plan_stale");
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_consumer_refusal_names_module_and_package() {
    let f = Fixture::new().await;
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({"ok":false,"refusals":[{"package":NAME,"version":"1.0.0","code":"skill_invalid","message":"unsupported runner"}]});
    let plan = f.prepare("refused").await;
    assert_eq!(plan["state"], "failed");
    assert_eq!(plan["refusal"]["code"], "consumer_refused");
    assert_eq!(plan["refusal"]["detail"]["module_id"], crate::WRITER_MODULE);
    assert_eq!(plan["refusal"]["detail"]["refusals"][0]["package"], NAME);
    assert_eq!(error_code(f.install(&plan).await), "plan_failed");
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_missing_unready_and_wrong_kind_consumer_fail_plan() {
    for mode in ["missing", "unready", "wrong-kind"] {
        let f = Fixture::new().await;
        match mode {
            "missing" => f.consumers.available.store(false, Ordering::SeqCst),
            "unready" => f.consumers.ready.store(false, Ordering::SeqCst),
            _ => *f.consumers.capability.lock().unwrap() = catalog_consumer::FLOW.into(),
        }
        let plan = f.prepare(mode).await;
        assert_eq!(plan["state"], "failed", "{plan}");
        assert_eq!(plan["refusal"]["code"], "consumer_unavailable");
        assert_eq!(plan["refusal"]["detail"]["module_id"], crate::WRITER_MODULE);
        assert_eq!(f.cingulate.card_count(), 0);
    }
}

#[tokio::test]
async fn catalog_refused_consumer_route_fails_plan_and_holds_generation() {
    let f = Fixture::new().await;
    f.consumers.has_role.store(false, Ordering::SeqCst);
    let plan = f.prepare("no-service-role").await;
    assert_eq!(plan["state"], "failed");
    assert_eq!(plan["refusal"]["code"], "consumer_unavailable");
    assert_eq!(plan["refusal"]["detail"]["module_id"], crate::WRITER_MODULE);
    assert_eq!(
        plan["refusal"]["detail"]["route_refusal"]["code"],
        "service_not_provided"
    );
    assert_eq!(
        plan["refusal"]["detail"]["route_refusal"]["detail"]["service_id"],
        catalog_consumer::SERVICE
    );
    assert_eq!(f.cingulate.card_count(), 0);
    f.consumers.has_role.store(true, Ordering::SeqCst);
    f.grant();
    let plan = f.prepare("role-lost-after-check").await;
    assert_eq!(plan["state"], "ready", "{plan}");
    f.consumers.has_role.store(false, Ordering::SeqCst);
    let installed = tool_result(f.install(&plan).await);
    let id = installed["generation_id"].as_str().unwrap();
    let generation = f
        .store()
        .catalog_generation(id, &f.tools.agents[0])
        .unwrap();
    assert_eq!(generation.state, "approved");
    let error = generation.error.unwrap();
    assert_eq!(error["code"], "consumer_unavailable");
    assert_eq!(error["detail"]["module_id"], crate::WRITER_MODULE);
    assert_eq!(
        error["detail"]["route_refusal"]["code"],
        "service_not_provided"
    );
    f.consumers.has_role.store(true, Ordering::SeqCst);
    assert_eq!(tool_result(f.install(&plan).await), installed);
    assert_eq!(
        f.store()
            .catalog_generation(id, &f.tools.agents[0])
            .unwrap()
            .state,
        "ready"
    );
}

#[tokio::test]
async fn catalog_prefetch_requires_all_checked_consumers_and_retries() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("prefetch").await;
    f.consumers.consumer.ready.store(false, Ordering::SeqCst);
    let installed = tool_result(f.install(&plan).await);
    let generation = installed["generation_id"].as_str().unwrap();
    let row = f
        .store()
        .catalog_generation(generation, &f.tools.agents[0])
        .unwrap();
    assert_eq!(row.state, "approved");
    assert_eq!(
        row.error.unwrap()["detail"]["module_id"],
        crate::WRITER_MODULE
    );
    assert_eq!(
        error_code(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                json!({"agent_id":f.tools.agents[0],"generation_id":generation})
            )
            .await
        ),
        "invalid_transition"
    );
    f.consumers.consumer.ready.store(true, Ordering::SeqCst);
    f.consumers.available.store(false, Ordering::SeqCst);
    tool_result(f.install(&plan).await);
    assert_eq!(
        f.store()
            .catalog_generation(generation, &f.tools.agents[0])
            .unwrap()
            .state,
        "approved"
    );
    f.consumers.available.store(true, Ordering::SeqCst);
    assert_eq!(tool_result(f.install(&plan).await), installed);
    let row = f
        .store()
        .catalog_generation(generation, &f.tools.agents[0])
        .unwrap();
    assert_eq!(row.state, "ready");
    assert!(row.error.is_none());
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_prefetch_refusal_holds_generation_for_retry() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("prefetch-refused").await;
    let refusals = json!([{"package":NAME,"reason":"archive unreadable"}]);
    *f.consumers.consumer.prefetch_refusals.lock().unwrap() = Some(refusals.clone());
    let installed = tool_result(f.install(&plan).await);
    let generation = installed["generation_id"].as_str().unwrap();
    let row = f
        .store()
        .catalog_generation(generation, &f.tools.agents[0])
        .unwrap();
    assert_eq!(row.state, "approved");
    let error = row.error.unwrap();
    assert_eq!(error["code"], "consumer_refused");
    assert_eq!(error["detail"]["module_id"], crate::WRITER_MODULE);
    assert_eq!(error["detail"]["refusals"], refusals);
    assert_eq!(
        error_code(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                json!({"agent_id":f.tools.agents[0],"generation_id":generation})
            )
            .await
        ),
        "invalid_transition"
    );
    *f.consumers.consumer.prefetch_refusals.lock().unwrap() = None;
    assert_eq!(tool_result(f.install(&plan).await), installed);
    let row = f
        .store()
        .catalog_generation(generation, &f.tools.agents[0])
        .unwrap();
    assert_eq!(row.state, "ready");
    assert!(row.error.is_none());
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_install_tool_validates_arguments_and_admission() {
    let f = Fixture::new().await;
    for args in [
        json!({"package":"bad name"}),
        json!({"package":NAME,"version":"^1.0.0"}),
        json!({"package":NAME,"version":"1.0"}),
        json!({"package":NAME,"version":"latest"}),
        json!({"package":NAME,"version":null}),
        json!({"package":NAME,"request_key":"caller-chosen"}),
        json!({"package":NAME,"target":{"agent_id":f.tools.agents[1]}}),
        json!({"plan_id":"old-plan"}),
    ] {
        assert_eq!(
            error_code(f.tools.call("catalog_install", args).await),
            "invalid_request"
        );
    }
    for tool in ["catalog_prepare", "catalog_plan", "catalog_generation"] {
        assert_eq!(
            error_code(f.tools.call(tool, json!({})).await),
            "unknown_tool"
        );
    }
    f.tools.admit(None);
    assert_eq!(
        error_code(f.install_package(NAME).await),
        "caller_forbidden"
    );
    assert_eq!(f.cingulate.card_count(), 0);
    for principal in [
        subc_protocol::Principal::Direct,
        subc_protocol::Principal::Unverified,
        crate::tests::reserved("prefrontal-core"),
        crate::tests::reserved("prefrontal-x"),
        crate::tests::reserved("basal-ganglia"),
    ] {
        for op in [AGENT_GENERATION, ACK_ACTIVATION] {
            let params = if op == AGENT_GENERATION {
                json!({"agent_id":f.tools.agents[0]})
            } else {
                json!({"agent_id":f.tools.agents[0],"generation_id":"unknown"})
            };
            assert_eq!(
                error_code(f.op(principal.clone(), op, params).await),
                "caller_forbidden"
            );
        }
    }
}

#[tokio::test]
async fn catalog_production_capabilities_fail_closed_by_token() {
    let mut f = Fixture::new().await;
    f.tools.handler.catalog_agent.capabilities = Arc::new(DaemonCapabilities::default());
    let plan = f.prepare("empty-caps").await;
    assert_eq!(plan["state"], "failed");
    assert_eq!(plan["refusal"]["code"], "no_matching_version");
    assert_eq!(
        plan["refusal"]["detail"]["missing_capabilities"][0],
        json!({"package":NAME,"capability":"cap/example.read@1"})
    );
    assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
    assert_eq!(f.cingulate.card_count(), 0);
}

#[test]
fn catalog_daemon_capabilities_use_only_ready_valid_tokens_and_warn_once() {
    struct Warnings(Arc<Mutex<Vec<String>>>);
    impl tracing::Subscriber for Warnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!("{}={value:?};", field.name()));
                }
            }
            if *event.metadata().level() == tracing::Level::WARN {
                let mut fields = Fields(String::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let module = |name, ready, provides| json!({"module_id":name,"ready":ready,"roles":[],"control_ops":[],"capabilities":{"provides":provides,"requires":[]}});
    let catalog = crate::fake_daemon::DaemonSnapshot::new(
        1,
        vec![],
        vec![
            module(
                "first",
                true,
                json!([
                    "cap-code-read/v1",
                    "cap-shell/v1",
                    "cap-code-read-extra/v1",
                    catalog_consumer::SKILL
                ]),
            ),
            module(
                "second",
                true,
                json!(["cap-code-read/v1", "cap-code-read-extra/v1"]),
            ),
            module("unready", false, json!(["cap-unready/v1"])),
        ],
    )
    .catalog;
    let source = DaemonCapabilities::default();
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
    for _ in 0..2 {
        assert_eq!(
            source.tokens(&catalog),
            vec!["cap/code.read@1", "cap/shell@1"]
        );
    }
    let captured = warnings.lock().unwrap();
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert!(captured[0].contains("cap-code-read-extra/v1"));
}

#[tokio::test]
async fn catalog_consumer_sections_must_be_nonblank_human_text_and_fit() {
    for section in [
        json!({"title":"not text"}),
        json!([]),
        json!(""),
        json!("  \n"),
        json!("x".repeat(crate::consent::CATALOG_CARD_MAX_BYTES)),
    ] {
        let f = Fixture::new().await;
        let too_large = section
            .as_str()
            .is_some_and(|s| s.len() >= crate::consent::CATALOG_CARD_MAX_BYTES);
        *f.consumers.consumer.check_reply.lock().unwrap() =
            json!({"ok":true,"card_section":section});
        let plan = f.prepare("bad-section").await;
        assert_eq!(plan["state"], "failed", "{plan}");
        assert_eq!(
            plan["refusal"]["code"],
            if too_large {
                "card_too_large"
            } else {
                "consumer_contract_violation"
            }
        );
        assert_eq!(plan["refusal"]["detail"]["module_id"], crate::WRITER_MODULE);
        assert_eq!(f.cingulate.card_count(), 0);
    }
}

#[test]
fn catalog_card_envelope_exact_byte_boundary() {
    let mut card = json!({"facts":[{"label":"Skills","value":""}]});
    let overhead = serde_json::to_vec(&json!({"method":"consent.request","params":card}))
        .unwrap()
        .len();
    card["facts"][0]["value"] = json!("x".repeat(1_310_720 - overhead));
    let sent = crate::consent_client::request_bytes("consent.request", &card).unwrap();
    assert_eq!(sent.len(), 1_310_720);
    assert_eq!(
        sent,
        serde_json::to_vec(&json!({"method":"consent.request","params":card})).unwrap()
    );
    crate::consent::check_catalog_card_size(&card).unwrap();
    let mut extra = card["facts"][0]["value"].as_str().unwrap().to_owned();
    extra.push('x');
    card["facts"][0]["value"] = json!(extra);
    assert_eq!(
        crate::consent::check_catalog_card_size(&card)
            .unwrap_err()
            .code,
        "card_too_large"
    );
}

#[tokio::test]
async fn catalog_third_party_scripts_force_card_despite_grant() {
    let f = Fixture::new().await;
    f.registry.serve_vectors();
    let status = &vectors("status")["records"][0];
    f.registry.serve("/v1/scopes/example/status",Reply::bytes(json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[{"feed_seq":1,"record":status["record"],"signature":status["signature"]}]}).to_string()));
    f.grant();
    let plan = f.prepare("scripts").await;
    assert_eq!(plan["state"], "ready", "{plan}");
    assert_eq!(plan["closure"][0]["has_scripts"], true);
    f.cingulate
        .script("consent.await", Effect::Answer("approve_once"));
    tool_result(f.install(&plan).await);
    assert_eq!(f.cingulate.card_count(), 1);
}

#[tokio::test]
async fn catalog_install_tool_corrupt_bytes_never_raise_card() {
    let f = Fixture::new().await;
    let status = script_free_package(&f.registry);
    f.registry.serve(
        &format!(
            "/v1/archives/{}",
            status["record"]["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(b"corrupt archive".to_vec()),
    );
    assert_eq!(
        error_code(
            f.tools
                .call("catalog_install", json!({"package":NAME,"version":"1.0.0"}))
                .await
        ),
        "record_mismatch"
    );
    assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_commit_revalidates_base_under_writer_lock() {
    let f = Fixture::new().await;
    let plan = f.prepare("commit-stale").await;
    f.cingulate
        .script("consent.await", Effect::Answer("approve_always_publisher"));
    let lock = f.tools.handler.writer.lock().await;
    let mut install = Box::pin(f.install(&plan));
    tokio::select! {
        _ = f.tools.handler.catalog_agent.authorized.notified() => {},
        outcome = &mut install => panic!("install completed before the writer lock was released: {outcome:?}"),
    }
    assert_eq!(f.cingulate.card_count(), 1);
    let detail = f
        .store()
        .catalog_prepared(plan["plan_id"].as_str().unwrap(), &f.tools.agents[0])
        .unwrap();
    f.store()
        .with_principal("test")
        .catalog_set_pins(
            entorhinal_core::catalog_agent::PinWriteRequest {
                agent_id: f.tools.agents[0].clone(),
                pins: detail.packages.into_iter().map(|p| p.pin).collect(),
                request_key: None,
            },
            101,
        )
        .unwrap();
    drop(lock);
    assert_eq!(error_code(install.await), "plan_stale");
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f.store().publisher_grants().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_commit_revalidates_publisher_coverage_under_writer_lock() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("grant-revoked").await;
    let lock = f.tools.handler.writer.lock().await;
    let mut install = Box::pin(f.install(&plan));
    tokio::select! {
        _ = f.tools.handler.catalog_agent.authorized.notified() => {},
        outcome = &mut install => panic!("install completed before the writer lock was released: {outcome:?}"),
    }
    f.store()
        .revoke_publisher_grant("test-grant", 101, &json!("test"))
        .unwrap();
    drop(lock);
    assert_eq!(error_code(install.await), "plan_stale");
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn catalog_atomic_pin_failure_rolls_back_generation_grant_and_receipt() {
    let f = Fixture::new().await;
    let plan = f.prepare("rollback").await;
    let sql = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    sql.execute_batch("CREATE TRIGGER fail_pins BEFORE INSERT ON catalog_pin BEGIN SELECT RAISE(ABORT,'injected pin failure'); END;").unwrap();
    f.cingulate
        .script("consent.await", Effect::Answer("approve_always_publisher"));
    assert_eq!(error_code(f.install(&plan).await), "storage_error");
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f.store().catalog_audit().unwrap().is_empty());
    sql.execute_batch("DROP TRIGGER fail_pins").unwrap();
    tool_result(f.install(&plan).await);
    assert_eq!(f.cingulate.card_count(), 1);
    assert_eq!(f.store().publisher_grants().unwrap().len(), 1);
    assert_eq!(
        f.store()
            .catalog_agent_generations(&f.tools.agents[0])
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn catalog_shared_install_does_not_commit_before_hub_is_ready() {
    let f = Fixture::new().await;
    f.store()
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0,hub_ready=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.grant();
    let plan = f.prepare("shared").await;
    assert_eq!(error_code(f.install(&plan).await), "hub_not_ready");
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn catalog_deny_is_terminal_and_does_not_install() {
    let f = Fixture::new().await;
    let plan = f.prepare("deny").await;
    f.cingulate.script("consent.await", Effect::Answer("deny"));
    assert_eq!(error_code(f.install(&plan).await), "consent_declined");
    assert_eq!(error_code(f.install(&plan).await), "consent_declined");
    assert_eq!(f.cingulate.card_count(), 1);
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(&f.tools.agents[0])
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn catalog_generations_hide_superseded_and_activation_needs_no_network() {
    let f = Fixture::new().await;
    f.grant();
    let first = f.prepare("old").await;
    let old = tool_result(f.install(&first).await);
    result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":f.tools.agents[0],"generation_id":old["generation_id"]}),
        )
        .await,
    );
    let second = f.prepare("new").await;
    let new = tool_result(f.install(&second).await);
    let before = f.consumers.consumer.calls.lock().unwrap().len();
    f.consumers.available.store(false, Ordering::SeqCst);
    result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":f.tools.agents[0],"generation_id":new["generation_id"]}),
        )
        .await,
    );
    let generations = f.generations();
    assert_eq!(generations.len(), 1);
    assert_eq!(generations[0]["generation_id"], new["generation_id"]);
    assert_eq!(generations[0]["state"], "active");
    let core = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            AGENT_GENERATION,
            json!({"agent_id":f.tools.agents[0]}),
        )
        .await,
    );
    assert_eq!(core["active"]["generation_id"], new["generation_id"]);
    assert_eq!(f.consumers.consumer.calls.lock().unwrap().len(), before);
}

#[tokio::test]
async fn catalog_superseded_activation_retry_refuses_without_wire_state() {
    use subc_client_rs::HandlerOutcome;
    let f = Fixture::new().await;
    f.grant();
    let mut ids = Vec::new();
    for key in ["old-ack", "new-ack"] {
        let plan = f.prepare(key).await;
        let generation = tool_result(f.install(&plan).await)["generation_id"].clone();
        let ack = json!({"agent_id":f.tools.agents[0],"generation_id":generation});
        let first = result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                ack.clone(),
            )
            .await,
        );
        assert_eq!(first["generation"]["state"], "active");
        assert_eq!(
            result(
                f.op(
                    crate::tests::reserved(crate::WRITER_MODULE),
                    ACK_ACTIVATION,
                    ack
                )
                .await
            ),
            first
        );
        ids.push(generation);
    }
    let retry = f
        .op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":f.tools.agents[0],"generation_id":ids[0]}),
        )
        .await;
    match retry {
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            assert_eq!(code, "invalid_transition");
            assert!(message.contains(ids[0].as_str().unwrap()));
            assert!(message.contains("newer generation is active"));
        }
        other => panic!("superseded acknowledgment must refuse, not expose local state: {other:?}"),
    }
    assert_eq!(
        f.store()
            .catalog_generation(ids[1].as_str().unwrap(), &f.tools.agents[0])
            .unwrap()
            .state,
        "active"
    );
}

#[tokio::test]
async fn catalog_blob_reads_refuse_only_tombstoned_bindings() {
    use crate::fake_daemon::{DaemonSnapshot, FakeDaemon};
    let mut f = Fixture::new().await;
    f.tools.handler.participant_discovery = Arc::new(FakeDaemon::new(DaemonSnapshot::new(
        1,
        vec![],
        vec![
            json!({"module_id":crate::WRITER_MODULE,"ready":true,"roles":[],"control_ops":[],"capabilities":{"provides":[catalog_consumer::SKILL],"requires":[]}}),
        ],
    )));
    f.grant();
    let plan = f.prepare("blob-status").await;
    let installed = tool_result(f.install(&plan).await);
    result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":f.tools.agents[0],"generation_id":installed["generation_id"]}),
        )
        .await,
    );
    let blobs = crate::catalog_blob::BlobStore::new(f.store().store_folder()).unwrap();
    let archive = blobs
        .read_verified(plan["closure"][0]["archive_sha256"].as_str().unwrap())
        .unwrap();
    let members = entorhinal_catalog::archive::read(&archive).unwrap();
    blobs.publish(members.get("ck.json").unwrap()).unwrap();
    for state in ["withdrawn", "tombstoned"] {
        serve_status_news(&f, state, if state == "withdrawn" { 2 } else { 3 });
        let mut trust = (f.tools.handler.catalog_agent.sources)(f.store(), "@example").unwrap();
        refresh(&mut trust).await.unwrap();
        for field in ["archive_sha256", "manifest_sha256"] {
            let answer = f
                .op(
                    crate::tests::reserved(crate::WRITER_MODULE),
                    crate::catalog_ops::READ_BLOB,
                    json!({"sha256":plan["closure"][0][field],"offset":0,"length":1}),
                )
                .await;
            if state == "withdrawn" {
                assert!(result(answer)["total"].as_u64().unwrap() > 0);
            } else {
                match answer {
                    subc_client_rs::HandlerOutcome::ErrorWithDetail { code, detail, .. } => {
                        assert_eq!(code, "version_tombstoned");
                        assert_eq!(detail["name"], NAME);
                        assert_eq!(detail["reason"], "registry security notice");
                    }
                    other => panic!("tombstoned bytes must not be served: {other:?}"),
                }
            }
        }
    }
    let mut pins = f.store().catalog_pins(&f.tools.agents[0]).unwrap();
    let mut shared = pins[0].clone();
    shared.name = "@example/healthy-shared".into();
    pins.push(shared);
    f.store()
        .with_principal("test")
        .catalog_set_pins(
            entorhinal_core::catalog_agent::PinWriteRequest {
                agent_id: f.tools.agents[0].clone(),
                pins,
                request_key: None,
            },
            101,
        )
        .unwrap();
    for field in ["archive_sha256", "manifest_sha256"] {
        result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                crate::catalog_ops::READ_BLOB,
                json!({"sha256":plan["closure"][0][field],"offset":0,"length":1}),
            )
            .await,
        );
    }
}

#[tokio::test]
async fn catalog_all_agent_roles_need_authorized_nonflow_nonworker_stamps() {
    let f = Fixture::new().await;
    for role in 0..4 {
        let stamp = f.tools.stamp(role);
        f.tools.admit(Some(&stamp));
        assert_eq!(
            error_code(f.tools.call("catalog_install", json!({})).await),
            "invalid_request"
        );
        let mut unauthorized = stamp.clone();
        unauthorized.owner_authorized = false;
        let mut flow = stamp.clone();
        flow.attributes.flow_id = Some("flow".into());
        let mut worker = stamp.clone();
        worker.kind = subc_protocol::scope::ScopeKind::Worker;
        let mut run = stamp.clone();
        run.attributes.run_id = Some("run".into());
        run.attributes.delegates = false;
        for stamp in [unauthorized, flow, worker, run] {
            f.tools.admit(Some(&stamp));
            assert_eq!(
                error_code(f.install_package(NAME).await),
                "caller_forbidden"
            );
        }
    }
}

#[tokio::test]
async fn catalog_losing_one_of_two_checked_consumers_holds_generation() {
    let f = Fixture::new().await;
    f.grant();
    let extra = Arc::new(FakeConsumer {
        folder: f.store().store_folder().to_owned(),
        check_reply: Mutex::new(json!({"ok":true,"card_section":"Additional skill checks"})),
        ready: AtomicBool::new(true),
        prefetch_refusals: Mutex::default(),
        calls: Mutex::default(),
    });
    *f.consumers.extra.lock().unwrap() = Some(extra.clone());
    let plan = f.prepare("two-consumers").await;
    assert_eq!(plan["state"], "ready", "{plan}");
    let detail = f.prepared_detail(&plan);
    assert_eq!(detail.checks.len(), 2);
    assert_eq!(detail.checks[0].module_id, "prefrontal");
    assert_eq!(detail.checks[0].card_section, "Verified skill section");
    assert_eq!(detail.checks[1].module_id, "zeta");
    assert_eq!(detail.checks[1].card_section, "Additional skill checks");
    *f.consumers.extra.lock().unwrap() = None;
    let installed = tool_result(f.install(&plan).await);
    let id = installed["generation_id"].as_str().unwrap();
    let generation = f
        .store()
        .catalog_generation(id, &f.tools.agents[0])
        .unwrap();
    assert_eq!(generation.state, "approved");
    assert_eq!(generation.error.unwrap()["detail"]["module_id"], "zeta");
    *f.consumers.extra.lock().unwrap() = Some(extra.clone());
    assert_eq!(tool_result(f.install(&plan).await), installed);
    assert_eq!(
        f.store()
            .catalog_generation(id, &f.tools.agents[0])
            .unwrap()
            .state,
        "ready"
    );
    assert_eq!(
        extra
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "catalog_consumer.prefetch")
            .count(),
        1
    );
}

fn forged_commit(f: &Fixture, plan: &Value) -> entorhinal_core::agent::consent::ConsentCommit {
    use entorhinal_core::agent::consent::*;
    let id = plan["plan_id"].as_str().unwrap();
    let arguments = json!({"plan_id":id});
    let target = f
        .store()
        .catalog_install_target(id, &f.tools.agents[0])
        .unwrap();
    ConsentCommit {
        request: ConsentRequest {
            identity: RequestIdentity {
                agent_id: f.tools.agents[0].clone(),
                tool: "catalog_install".into(),
                request_key: id.into(),
            },
            args_digest: cortexkit_role_tool_provider::catalog::composition_digest(&arguments)
                .unwrap(),
            scope_ref: f.tools.stamp(0).scope_ref,
            scope_epoch: 7,
            created_at_ms: 100,
            elicitation_id: None,
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        },
        authorization: Authorization::Card {
            id: "unrecorded".into(),
            answer: "approve_once".into(),
        },
        action: "catalog_install".into(),
        target: json!(ConsentWrite {
            tool: "catalog_install".into(),
            arguments,
            target,
            grant_class: None,
            scope_id: None,
            folder_checkout: None,
            card_policy: Default::default(),
        }),
        granted: None,
        now_ms: 100,
    }
}
#[tokio::test]
async fn catalog_commit_requires_recorded_approval() {
    let f = Fixture::new().await;
    let plan = f.prepare("recorded").await;
    let error = f
        .store()
        .with_principal("agent")
        .with_consent_commit(forged_commit(&f, &plan))
        .catalog_install(plan["plan_id"].as_str().unwrap(), 100)
        .unwrap_err();
    let error = HandlerError::from(error);
    assert_eq!(error.code, "consent_lost");
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
}
#[tokio::test]
async fn catalog_commit_requires_exact_approved_target() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("binding").await;
    let mut commit = forged_commit(&f, &plan);
    commit.authorization = entorhinal_core::agent::consent::Authorization::PublisherGrants {
        ids: vec!["test-grant".into()],
    };
    commit.target["target"]["prepared"]["checks"][0]["card_section"] =
        json!("Text different from the approved plan");
    let error = f
        .store()
        .with_principal("agent")
        .with_consent_commit(commit)
        .catalog_install(plan["plan_id"].as_str().unwrap(), 100)
        .unwrap_err();
    assert_eq!(HandlerError::from(error).code, "plan_stale");
    assert!(f
        .store()
        .catalog_pins(&f.tools.agents[0])
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn catalog_always_choice_is_install_only_and_never_root_certified() {
    let f = Fixture::new().await;
    let plan = f.prepare("options").await;
    let id = plan["plan_id"].as_str().unwrap();
    let mut stored = f.store().catalog_plan(id, &f.tools.agents[0]).unwrap();
    let mut detail = f.store().catalog_prepared(id, &f.tools.agents[0]).unwrap();
    let has_always = |card: Value| {
        card["options"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["id"] == "approve_always_publisher")
    };
    assert!(has_always(
        preview_card(&f.store(), &stored, &detail).unwrap()
    ));
    stored.operation = "upgrade".into();
    assert!(!has_always(
        preview_card(&f.store(), &stored, &detail).unwrap()
    ));
    stored.operation = "install".into();
    detail.packages[0].root_certified = true;
    assert!(!has_always(
        preview_card(&f.store(), &stored, &detail).unwrap()
    ));
}

fn serve_status_news(f: &Fixture, state: &str, seq: u64) {
    let mut status: Value =
        serde_json::from_str(&f.store().catalog_statuses(URL).unwrap()[0].canonical).unwrap();
    status["state"] = json!(state);
    status["sequence"] = json!(seq);
    status["reason"] = json!("registry security notice");
    status["compromise_from"] = if state == "revoked" {
        status["published_at"].clone()
    } else {
        Value::Null
    };
    let signed = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":seq,"records":[{"feed_seq":seq,"record":signed["record"],"signature":signed["signature"]}]});
    let after = f.store().catalog_feed_seq("@example").unwrap().unwrap();
    f.registry.serve(
        &format!("/v1/scopes/example/status?after={after}"),
        Reply::bytes(feed.to_string()),
    );
    f.registry.serve(
        &format!("/v1/scopes/example/status?after={seq}"),
        Reply::bytes(feed.to_string()),
    );
}
#[tokio::test]
async fn catalog_status_news_views_and_prepare_named_refusal() {
    let f = Fixture::new().await;
    f.grant();
    let plan = f.prepare("status-plan").await;
    let installed = tool_result(f.install(&plan).await);
    let id = installed["generation_id"].as_str().unwrap();
    let agent = &f.tools.agents[0];
    let available = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            AGENT_GENERATION,
            json!({"agent_id":agent}),
        )
        .await,
    );
    assert!(available["ready"][0].get("pinned_status").is_none());
    let before_news = f.store().catalog_generation(id, agent).unwrap();
    serve_status_news(&f, "withdrawn", 2);
    let mut trust = (f.tools.handler.catalog_agent.sources)(f.store(), "@example").unwrap();
    refresh(&mut trust).await.unwrap();
    assert!(generation_reply(&before_news)
        .get("pinned_status")
        .is_none());
    let withdrawn = f.generations();
    assert_eq!(withdrawn[0]["state"], "ready");
    assert_eq!(withdrawn[0]["pinned_status"][0]["state"], "withdrawn");
    assert_eq!(
        withdrawn[0]["pinned_status"][0]["reason"],
        "registry security notice"
    );
    result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            json!({"agent_id":agent,"generation_id":id}),
        )
        .await,
    );
    serve_status_news(&f, "revoked", 3);
    refresh(&mut trust).await.unwrap();
    let degraded = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            AGENT_GENERATION,
            json!({"agent_id":agent}),
        )
        .await,
    );
    assert_eq!(degraded["active"]["state"], "degraded");
    assert_eq!(
        degraded["active"]["error"],
        json!({"code":"pinned_revoked","name":NAME,"version":"1.0.0","reason":"registry security notice"})
    );
    // A revoked current pin is refused from freshly refreshed status, before any
    // package is listed or verified. Resolution would also end in
    // `version_revoked`, but only after fetching every version's record.
    let before = f.registry.calls.lock().unwrap().len();
    let refused = f.prepare("revoked-plan").await;
    assert_eq!(refused["state"], "failed");
    assert_eq!(refused["refusal"]["code"], "version_revoked");
    assert_eq!(refused["refusal"]["detail"]["name"], NAME);
    let calls = f.registry.calls.lock().unwrap();
    assert!(
        !calls[before..]
            .iter()
            .any(|path| path.contains("/v1/packages/")),
        "a revoked current pin must be refused before any package request: {:?}",
        &calls[before..]
    );
}

#[tokio::test(start_paused = true)]
async fn catalog_install_tool_preparation_sql_is_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    let f = finish(Fixture::new()).await;
    let path = "/v1/registry/keys";
    let response = f.registry.replies.lock().unwrap()[path].clone();
    let fetching_keys = Arc::new(tokio::sync::Notify::new());
    let release_keys = Arc::new(tokio::sync::Notify::new());
    f.registry.serve(
        path,
        Reply {
            entered: Some(fetching_keys.clone()),
            release: Some(release_keys.clone()),
            ..response.clone()
        },
    );
    let held = HeldSql::new(f.store()).await;
    let mut request = Box::pin(f.install_package(NAME));
    // The initial reads use separate SQLite connections and do not wait for the
    // held writer. Track the write that runs after the key reply instead.
    finish(async {
        tokio::select! {
            _ = fetching_keys.notified() => {},
            outcome = &mut request => panic!("install returned before fetching registry keys: {outcome:?}"),
        }
    })
    .await;
    let (request, entered) = tracked(request);
    let mut request = Box::pin(request);
    release_keys.notify_one();
    started(request.as_mut(), &entered).await;
    assert!(poll(request.as_mut()).is_pending());
    responsive(&f.tools.handler).await;
    tokio::time::advance(std::time::Duration::from_millis(110_001)).await;
    let answer = poll(request.as_mut());
    held.finish().await;
    assert!(
        matches!(answer, std::task::Poll::Ready(outcome) if tool_result(outcome.clone()) == json!({"state":"preparing","package":NAME}))
    );
    drop(request);
    f.registry.serve(path, response);
    tokio::time::resume();
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = tool_result(f.install_package(NAME).await);
    assert_eq!(reply["state"], "installed");
}

#[tokio::test(start_paused = true)]
async fn catalog_prefetch_sql_is_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, HeldSql};
    let f = finish(Fixture::new()).await;
    let plan = finish(f.prepare("held-prefetch")).await;
    f.grant();
    f.consumers.consumer.ready.store(false, Ordering::SeqCst);
    let installed = tool_result(finish(f.install(&plan)).await);
    let generation = installed["generation_id"].as_str().unwrap();
    f.consumers.consumer.ready.store(true, Ordering::SeqCst);
    f.consumers.consumer.calls.lock().unwrap().clear();
    let held = HeldSql::new(f.store()).await;
    let mut request = Box::pin(f.tools.handler.prefetch_catalog(
        &f.tools.agents[0],
        generation,
        Instant::now() + std::time::Duration::from_secs(110),
    ));
    loop {
        tokio::select! {
            result = &mut request => panic!("prefetch finished while SQL was held: {result:?}"),
            () = tokio::task::yield_now() => {
                if f.consumers.consumer.calls.lock().unwrap().iter().any(|(m,_)| m == "catalog_consumer.prefetch") { break; }
            }
        }
    }
    responsive(&f.tools.handler).await;
    tokio::time::advance(std::time::Duration::from_millis(110_001)).await;
    let answer = poll(request.as_mut());
    held.finish().await;
    assert!(
        matches!(answer, std::task::Poll::Ready(Err(error)) if error.code == "catalog_timeout")
    );
    drop(request);
    finish(f.tools.handler.prefetch_catalog(
        &f.tools.agents[0],
        generation,
        Instant::now() + std::time::Duration::from_secs(110),
    ))
    .await
    .unwrap();
    assert_eq!(
        f.store()
            .catalog_generation(generation, &f.tools.agents[0])
            .unwrap()
            .state,
        "ready"
    );
}

#[tokio::test(start_paused = true)]
async fn catalog_activation_sql_is_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    let f = finish(Fixture::new()).await;
    let plan = finish(f.prepare("held-activation")).await;
    f.grant();
    let installed = tool_result(finish(f.install(&plan)).await);
    let generation = installed["generation_id"].as_str().unwrap();
    let held = HeldSql::new(f.store()).await;
    let ack = json!({"agent_id":f.tools.agents[0],"generation_id":generation});
    let (request, entered) = tracked(f.op(
        crate::tests::reserved(crate::WRITER_MODULE),
        ACK_ACTIVATION,
        ack.clone(),
    ));
    let mut request = Box::pin(request);
    started(request.as_mut(), &entered).await;
    assert!(poll(request.as_mut()).is_pending());
    responsive(&f.tools.handler).await;
    tokio::time::advance(std::time::Duration::from_millis(25_001)).await;
    let answer = poll(request.as_mut());
    held.finish().await;
    assert!(
        matches!(answer, std::task::Poll::Ready(outcome) if error_code(outcome.clone()) == "catalog_timeout")
    );
    drop(request);
    let active = result(
        finish(f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            ack,
        ))
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    assert_eq!(
        f.store()
            .catalog_agent_generations(&f.tools.agents[0])
            .unwrap()
            .len(),
        1
    );
}
