use super::*;
use crate::catalog_network::{Limits, RegistryClient};
use crate::catalog_trust::tests::{signed, vectors};
use crate::fake_cingulate::{Effect, FakeCingulate};
use crate::fake_registry::CatalogTestStore as _;
use crate::fake_registry::{FakeRegistry, Reply};
use crate::log_client::{LogTransport, TransportError};
use crate::tool_provider::tests::{
    error_code, module_result as result, tool_result, Fixture as Tools,
};
use crate::{Principal, RouteAdmission, RouteKey};
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::time::Instant;

const NAME: &str = "@example/hello-skill";
const FLOW_NAME: &str = "@example/hello-flow";
const URL: &str = "https://registry.example.invalid";
pub(crate) fn consumer_role() -> Value {
    json!({"role":"internal_service","service_id":catalog_consumer::SERVICE,"transport":"bulk","agent_facing":false,"operations":["catalog_consumer.check","catalog_consumer.prefetch"]})
}
pub(crate) struct TestCapabilities;
#[path = "catalog_app_install/tests.rs"]
pub(crate) mod app_install;
#[path = "catalog_install_target/cutover_coverage.rs"]
mod cutover_coverage;
#[path = "catalog_install_target_tests.rs"]
pub(crate) mod install_target;
#[path = "catalog_install_target/option_grant_tests.rs"]
mod option_grant;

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
        .catalog_registry_add_test(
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

pub(crate) async fn fleet_connect_fixture(
    handler: &mut crate::ProjectsHandler,
    names: [&str; 2],
) -> (FakeRegistry, Arc<FakeConsumers>) {
    let registry = target_for_fleet_test(handler).await;
    let record_key = &vectors("record")["keys"]["trusted"];
    let status_key = &vectors("statements")["keys"]["registry_status"][0];
    for name in names {
        install_target::serve_flow_versions(
            &registry,
            name,
            record_key,
            status_key,
            "test-registry-1",
            &["1.0.0"],
        );
    }
    install_target::serve_empty_feed(&registry, "example");
    let consumers = fixture_consumers(&handler.with_store(|store| Ok(store.clone())).unwrap());
    *consumers.capability.lock().unwrap() = catalog_consumer::FLOW.into();
    consumers.set_connection_needs(false);
    handler.catalog_agent.consumers = consumers.clone();
    (registry, consumers)
}
impl LocalCapabilities for TestCapabilities {
    fn tokens(&self, _: &crate::module_table::ModuleTable) -> Vec<String> {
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
            "catalog_consumer.check" => {
                let mut reply = self.check_reply.lock().unwrap().clone();
                let refuses_words = reply
                    .as_object_mut()
                    .unwrap()
                    .remove("refuses_words")
                    .is_some();
                if refuses_words && accepts_card_words(&params) {
                    return Err(TransportError::Refusal {
                        code: "invalid_params".into(),
                        message: Some("unknown feature in accepts".into()),
                        detail: None,
                    });
                }
                reply
            }
            "catalog_consumer.prefetch" => match &*self.prefetch_refusals.lock().unwrap() {
                Some(refusals) => json!({"ready":false,"refusals":refusals}),
                None => json!({"ready":self.ready.load(Ordering::SeqCst)}),
            },
            _ => panic!("unexpected consumer method {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

fn accepts_card_words(params: &Value) -> bool {
    params["accepts"]
        .as_array()
        .is_some_and(|accepts| accepts.iter().any(|a| a == crate::consent_words::ACCEPTS))
}
pub(crate) struct FakeConsumers {
    consumer: Arc<FakeConsumer>,
    available: AtomicBool,
    ready: AtomicBool,
    capability: Mutex<String>,
    extra: Mutex<Option<Arc<FakeConsumer>>>,
    extra_capability: Mutex<String>,
    extra_provides: Mutex<Vec<&'static str>>,
    extra_state: Mutex<Option<&'static str>>,
    has_role: AtomicBool,
    cingulate_picks: AtomicBool,
    cingulate_applies_to: AtomicBool,
    /// More daemon catalog rows, such as modules that consume no package kind.
    pub(crate) listed: Mutex<Vec<Value>>,
}

impl FakeConsumers {
    pub(crate) fn set_connection_needs(&self, needs: bool) {
        self.set_connection_needs_reply(needs.then(|| json!([{"provider":"notion"}])));
    }

    pub(crate) fn set_connection_needs_reply(&self, needs: Option<Value>) {
        let mut reply = json!({"ok":true,"card_section":"Verified flow section"});
        if let Some(needs) = needs {
            reply["needs"] = needs;
        }
        *self.consumer.check_reply.lock().unwrap() = reply;
    }

    pub(crate) fn connection_check(&self) -> Value {
        let (method, params) = self
            .consumer
            .calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(method, params)| {
                method == "catalog_consumer.check" && params.get("connect_ref").is_some()
            })
            .expect("a check requested connection information")
            .clone();
        json!({"method":method,"params":params})
    }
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
        extra_provides: Mutex::default(),
        extra_state: Mutex::default(),
        has_role: AtomicBool::new(true),
        cingulate_picks: AtomicBool::new(false),
        cingulate_applies_to: AtomicBool::new(false),
        listed: Mutex::default(),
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
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        let roles = if self.has_role.load(Ordering::SeqCst) {
            vec![consumer_role()]
        } else {
            vec![]
        };
        let mut modules = if self.available.load(Ordering::SeqCst) {
            vec![
                json!({"module_id":crate::WRITER_MODULE,"display_name":"Agent Coordination","ready":self.ready.load(Ordering::SeqCst),"roles":roles,"control_ops":[],"capabilities":{"provides":[*self.capability.lock().unwrap()],"requires":[]}}),
            ]
        } else {
            vec![]
        };
        if self.extra.lock().unwrap().is_some() {
            let state = *self.extra_state.lock().unwrap();
            let mut provides = vec![self.extra_capability.lock().unwrap().clone()];
            provides.extend(
                self.extra_provides
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|cap| (*cap).to_owned()),
            );
            modules.push(json!({"module_id":"zeta","ready":state.is_none_or(|s| s == "running"),"state":state,"roles":roles,"control_ops":[],"capabilities":{"provides":provides,"requires":[]}}));
        }
        let mut cingulate_capabilities = Vec::new();
        if self.cingulate_picks.load(Ordering::SeqCst) {
            cingulate_capabilities.push(crate::consent::CARD_PICKS_CAPABILITY);
        }
        if self.cingulate_applies_to.load(Ordering::SeqCst) {
            cingulate_capabilities.push("card-applies-to/v1");
        }
        if !cingulate_capabilities.is_empty() {
            modules.push(json!({"module_id":"cingulate","ready":true,"roles":[],"control_ops":[],"capabilities":{"provides":cingulate_capabilities,"requires":[]}}));
        }
        modules.extend(self.listed.lock().unwrap().iter().cloned());
        Ok(crate::module_table::ModuleTable::from_catalog(
            crate::fake_daemon::DaemonSnapshot::new(1, vec![], modules).catalog,
        ))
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

pub(crate) fn assert_agent_pin_tables_dropped(store: &RegistryStore) {
    let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('catalog_pin','catalog_pin_set')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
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
            .catalog_registry_add_test(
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
    async fn install_package(&self, package: &str) -> subc_client_rs::HandlerOutcome {
        self.tools
            .call("catalog_install", json!({"package":package}))
            .await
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
    assert_eq!(card["facts"][1]["value"], section);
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

fn use_proof_fixture_agent(f: &mut Fixture) {
    let id = "agent_0000000000000002";
    let conn = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    crate::served_vectors::seed_agent(&conn, id, "Catalog proof assistant", None, false, false);
    f.tools.agents[0] = id.into();
    f.tools.admit(Some(&f.tools.stamp(0)));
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
        grant_containers: vec![],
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
    assert_eq!(card["facts"][1]["value"], "Verified skill section");
    assert_eq!(card["facts"][1]["label"], "Skills (Agent Coordination)");
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(selection.pins.len(), 1);
    assert_agent_pin_tables_dropped(&f.store());
    assert_eq!(
        selection.pins[0].source.catalog().unwrap().archive_sha256,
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

#[tokio::test]
async fn catalog_consumer_card_words_are_negotiated_only_for_the_initial_install_card() {
    for (v2, advertised, refuses, malformed) in [
        (false, true, false, false),
        (false, false, false, false),
        (false, true, true, false),
        (false, true, false, true),
        (true, true, false, false),
        (true, true, true, false),
    ] {
        let mut f = Fixture::new().await;
        f.tools.handler.legacy_review_retired = v2;
        if advertised {
            f.consumers.listed.lock().unwrap().push(json!({
                "module_id":"cingulate", "ready":true, "roles":[], "control_ops":[],
                "capabilities":{"provides":[crate::consent_words::CAPABILITY],"requires":[]}
            }));
        }
        f.cingulate.take_card_words();
        let mut reply = json!({"ok":true,"card_section":"Verified skill section"});
        if refuses {
            reply["refuses_words"] = json!(true);
        } else {
            let module = if malformed {
                "other-module"
            } else {
                crate::WRITER_MODULE
            };
            reply["card_section_words"] =
                json!({"join":"lines","of":[{"module":module,"code":"sample_skill_text"}]});
        }
        *f.consumers.consumer.check_reply.lock().unwrap() = reply;
        assert_eq!(
            tool_result(f.install_package(NAME).await)["state"],
            "waiting_for_approval"
        );
        let check_calls = || {
            f.consumers
                .consumer
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method == "catalog_consumer.check")
                .map(|(_, params)| params.clone())
                .collect::<Vec<_>>()
        };
        let checks = check_calls();
        assert_eq!(checks.len(), if refuses { 2 } else { 1 });
        assert_eq!(accepts_card_words(&checks[0]), advertised);
        if refuses {
            let mut first = checks[0].clone();
            first["accepts"]
                .as_array_mut()
                .unwrap()
                .retain(|accepts| accepts != crate::consent_words::ACCEPTS);
            if first["accepts"].as_array().unwrap().is_empty() {
                first.as_object_mut().unwrap().remove("accepts");
            }
            assert_eq!(first, checks[1]);
        }
        let card = f
            .cingulate
            .calls()
            .into_iter()
            .find(|call| call.method == "consent.request")
            .unwrap()
            .params;
        assert_eq!(
            card.get("words").is_some(),
            advertised && !refuses && !malformed
        );
        assert!(card
            .pointer("/scope/target/target/prepared/checks/0/card_section_words")
            .is_none());

        *f.consumers.consumer.check_reply.lock().unwrap() = json!({
            "ok":true,"card_section":"Verified skill section",
            "card_section_words":{"join":"lines","of":[{"code":"different_words"}]}
        });
        f.cingulate
            .script("consent.await", Effect::AnswerWithPresence);
        assert_eq!(
            tool_result(f.install_package(NAME).await)["state"],
            "installed"
        );
        assert_eq!(
            f.cingulate
                .calls()
                .iter()
                .filter(|call| call.method == "consent.request")
                .count(),
            1
        );
        assert!(check_calls()[checks.len()..]
            .iter()
            .all(|params| !accepts_card_words(params)));
    }
}

#[tokio::test]
async fn catalog_install_tool_card_applies_to_requires_cingulate_capability() {
    async fn capture(advertises_applies_to: bool) -> Value {
        let mut f = Fixture::new().await;
        use_proof_fixture_agent(&mut f);
        f.consumers.cingulate_picks.store(true, Ordering::SeqCst);
        f.consumers
            .cingulate_applies_to
            .store(advertises_applies_to, Ordering::SeqCst);
        f.cingulate
            .script("consent.await", Effect::AnswerWithPresence);
        let installed = tool_result(f.install_package(NAME).await);
        assert_eq!(installed["state"], "installed");
        assert_eq!(f.cingulate.card_count(), 1);
        // The fake creates a card only after the Cingulate decoder accepts the request.
        let mut card = agent_requests_install_card(&f);
        // The freshly minted connection reference changes on every proposal.
        *card
            .pointer_mut("/scope/target/target/prepared/connect_ref")
            .unwrap() = json!("0".repeat(32));
        card
    }

    let legacy = capture(false).await;
    assert!(legacy.get("applies_to").is_none());
    let card = capture(true).await;
    let mut unmarked = card.clone();
    assert_eq!(
        unmarked.as_object_mut().unwrap().remove("applies_to"),
        Some(json!("every_computer"))
    );
    assert_eq!(unmarked, legacy);

    let request = crate::consent_client::request_bytes("consent.request", &card).unwrap();
    let record = json!({
        "case":"every_computer",
        "request_bytes":String::from_utf8(request).unwrap(),
    });
    crate::served_vectors::published_file(
        "catalog-card-picks-v1",
        "applies-to.json",
        vec![format!("  {record}")],
    );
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
        "Install and trust this publisher once"
    );
    assert_eq!(card["options"].as_array().unwrap().len(), 2);
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert_agent_requests_install_audit(&f, &reply, "card").await;
}
fn install_audit(f: &Fixture) -> Vec<entorhinal_core::agent::consent::AuditRow> {
    let mut rows = f.store().agent_audit_page(None, None, None).unwrap().rows;
    rows.retain(|row| row.action == "catalog_install");
    rows
}

/// A refused card ends its request with one audit row, and the same arguments
/// then file a new card, although nothing about the install set has changed.
#[tokio::test]
async fn catalog_install_tool_asks_again_after_a_final_refusal() {
    use entorhinal_core::agent::consent::Authorization;
    for (code, answer) in [
        ("consent_declined", "deny"),
        ("consent_expired", "expired"),
        ("consent_lost", "lost"),
        ("operator_approval_stale", "approve_once"),
    ] {
        let f = Fixture::new().await;
        assert_eq!(
            tool_result(f.install_package(NAME).await),
            json!({"state":"waiting_for_approval","card_id":"el_1"})
        );
        match code {
            "consent_declined" => f.cingulate.script("consent.await", Effect::Answer("deny")),
            "consent_expired" => f
                .cingulate
                .set_now(clock() + crate::consent::CARD_LIFETIME_MS),
            "consent_lost" => f
                .cingulate
                .script("consent.get", Effect::Refuse("elicitation_not_found")),
            _ => {
                // The approval covers the registries the card was prepared with.
                f.store()
                    .catalog_registry_add_test(
                        "https://other.example.invalid",
                        &["@other".into()],
                        false,
                        "test-registry-1",
                        vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                            .as_str()
                            .unwrap(),
                        100,
                    )
                    .unwrap();
                f.cingulate
                    .script("consent.await", Effect::AnswerWithPresence);
            }
        }
        let refused = f.install_package(NAME).await;
        if code == "consent_declined" {
            assert_eq!(tool_result(refused), json!({"state":"declined"}));
        } else {
            assert_eq!(error_code(refused), code);
        }
        assert_eq!(f.cingulate.card_count(), 1, "{code}");
        assert!(f
            .store()
            .catalog_install_selection()
            .unwrap()
            .closure
            .is_empty());
        let audit = install_audit(&f);
        assert_eq!(audit.len(), 1, "{code}");
        assert_eq!(audit[0].agent_id, f.tools.agents[0]);
        assert_eq!(audit[0].target, json!({"package":NAME,"version":"1.0.0"}));
        assert_eq!(audit[0].outcome["error"]["code"], code);
        assert_eq!(
            audit[0].authorization,
            Authorization::Card {
                id: "el_1".into(),
                answer: answer.into(),
            },
            "{code}"
        );
        // Never save a refused row under 0.1.184's unsuffixed key
        // (`propose:<hash>:<20-digit-rev>`), which 0.1.184 replays as installed.
        let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
        let refused_key: String = db
            .query_row(
                "SELECT request_key FROM consent_request WHERE tool='catalog_install' AND state='refused'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            refused_key.ends_with(":0000000000"),
            "{code}: refused row must keep a numeric suffix, got {refused_key}"
        );
        let unsuffixed = refused_key.strip_suffix(":0000000000").unwrap();
        let unsuffixed_count: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM consent_request WHERE tool='catalog_install' AND request_key=?1",
                [unsuffixed],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unsuffixed_count, 0, "{code}");

        if code == "consent_expired" {
            // Keep FakeCingulate's clock aligned with the fixture's frozen handler clock.
            f.cingulate.set_now(clock());
        }
        f.cingulate
            .script("consent.await", Effect::AnswerWithPresence);
        let installed = tool_result(f.install_package(NAME).await);
        assert_eq!(installed["state"], "installed", "{code}: {installed}");
        assert_eq!(f.cingulate.card_count(), 2, "{code}");
        assert_eq!(
            f.store().catalog_install_selection().unwrap().pins[0]
                .card_id
                .as_deref(),
            Some("el_2")
        );
        assert_eq!(install_audit(&f).len(), 2, "{code}");
    }
}

/// A failure that may pass keeps the approved request open, so the retry uses
/// the same card.
#[tokio::test]
async fn catalog_install_tool_keeps_an_approved_card_after_a_storage_failure() {
    let f = Fixture::new().await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_install BEFORE INSERT ON catalog_install_pin BEGIN SELECT RAISE(ABORT,'test install write failure'); END").unwrap();
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(error_code(f.install_package(NAME).await), "storage_error");
    assert!(install_audit(&f).is_empty());
    db.execute_batch("DROP TRIGGER fail_install").unwrap();
    let installed = tool_result(f.install_package(NAME).await);
    assert_eq!(installed["state"], "installed", "{installed}");
    assert_eq!(f.cingulate.card_count(), 1);
    assert_eq!(install_audit(&f).len(), 1);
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
                "operation_retired"
            );
        }
    }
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
    let catalog = crate::module_table::ModuleTable::from_catalog(catalog);
    let source = DaemonCapabilities::default();
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _subscriber = crate::test_logs::set_default(Warnings(warnings.clone()));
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
/// The live Alfonso install card names the package `<name>@<version>` and each
/// consumer by plain display name. No live card builder may show a raw `plan:`
/// or `generation:` id where a person reads it: the retired per-Alfonso path
/// did (see the historical `records.json`), and this test fails if one does.
#[tokio::test]
async fn catalog_install_consent_card_names_package_and_consumers() {
    let mut f = Fixture::new().await;
    use_proof_fixture_agent(&mut f);
    f.consumers.cingulate_picks.store(true, Ordering::SeqCst);
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok": true,
        "card_section": "Verified skill section",
        "card_picks": {
            "sections": [{
                "key": "boards",
                "kind": "board",
                "label": "Boards to enable",
                "min": 1,
                "max": 2,
                "options": [
                    {"id": "board-tidy", "label": "Board tidy"},
                    {"id": "board-inbox", "label": "Inbox"},
                ],
            }],
        },
    });
    let waiting = tool_result(f.install_package(NAME).await);
    assert_eq!(waiting["state"], "waiting_for_approval");
    let card_id = waiting["card_id"]
        .as_str()
        .expect("pending install card id")
        .to_owned();

    // The fake files the card only after the Cingulate decoder accepts it.
    let card = agent_requests_install_card(&f);
    assert_eq!(
        card["target"],
        json!({"kind": "catalog_plan", "label": "@example/hello-skill@1.0.0"})
    );
    assert_eq!(
        card["facts"],
        json!([
            {"label": "Outside publisher", "value": "@example · e59aba440dbd\n@example/hello-skill 1.0.0"},
            {"label": "Skills (Agent Coordination)", "value": "Verified skill section"}
        ])
    );
    for (field, text) in [
        ("title", card["title"].clone()),
        ("prompt", card["prompt"].clone()),
        ("target.label", card["target"]["label"].clone()),
        ("facts[0].label", card["facts"][0]["label"].clone()),
        ("facts[0].value", card["facts"][0]["value"].clone()),
    ] {
        let text = text.as_str().expect("card text is a string");
        for marker in ["plan:", "generation:"] {
            assert!(!text.contains(marker), "{field} shows a raw id: {text}");
        }
    }

    let selections = json!({"boards": ["board-tidy"]});
    f.cingulate
        .answer_picks(
            &card_id,
            card["picks_digest"].as_str().expect("picks digest"),
            &selections,
            true,
        )
        .expect("answer the install card picks");
    let installed = tool_result(f.install_package(NAME).await);
    assert_eq!(installed["state"], "installed");

    let mut card = agent_requests_install_card(&f);
    // The freshly minted connection reference changes on every proposal.
    *card
        .pointer_mut("/scope/target/target/prepared/connect_ref")
        .unwrap() = json!("0".repeat(32));
    let request = crate::consent_client::request_bytes("consent.request", &card).unwrap();
    crate::served_vectors::published_file(
        "catalog-card-picks-v1",
        "install-card-with-picks.json",
        vec![format!(
            "  {}",
            json!({
                "case": "install_with_picks",
                "request_bytes": String::from_utf8(request).unwrap(),
            })
        )],
    );
}
