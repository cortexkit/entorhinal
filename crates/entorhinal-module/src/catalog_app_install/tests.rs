use super::*;
use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
use crate::catalog_app_install::{APP_INSTALL, TRUST_PUBLISHER};
use crate::served_vectors::{published_file, refusal};
use entorhinal_catalog::{archive, sha256_hex};
use entorhinal_core::catalog_agent::{CatalogPin, PinWriteRequest, APP_PLAN_TTL_MS};
use subc_client_rs::HandlerOutcome;

const FIRST_PARTY: &str = "@cortexkit/alpha-skill";
const ALFONSO: &str = "agent_a1f00001";

#[derive(Default)]
struct AppConfirmation {
    calls: Mutex<Vec<(Option<String>, String)>>,
    decline: AtomicBool,
}

#[async_trait]
impl OperatorConfirmer for AppConfirmation {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push((None, summary.into()));
        if self.decline.load(Ordering::SeqCst) {
            return Err(OperatorConfirmError::Declined);
        }
        Ok(())
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        _: RouteKey,
        op: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.calls
            .lock()
            .unwrap()
            .push((Some(op.into()), summary.into()));
        if self.decline.load(Ordering::SeqCst) {
            return Err(OperatorConfirmError::Declined);
        }
        Ok(())
    }
}

fn configure_app(f: &mut Fixture) -> Arc<AppConfirmation> {
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    crate::served_vectors::seed_agent(&db, ALFONSO, "Catalog Alfonso", None, false, false);
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    confirm
}

fn install_args(agent: &str, package: &str, request_key: &str) -> Value {
    json!({"agent_id":agent,"package":package,"version":"1.0.0","request_key":request_key})
}

fn fingerprint() -> Value {
    vectors("record")["keys"]["trusted"]["fingerprint"].clone()
}

fn trust_args(agent: &str, request_key: &str) -> Value {
    json!({"agent_id":agent,"fingerprint":fingerprint(),"request_key":request_key})
}

fn serve_first_party(f: &mut Fixture, dependency: bool) {
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let status_key = &statements["keys"]["registry_status"][0];
    let cert = &statements["ck-key-cert/v1"]["cases"][0]["served"];
    let store = f.store();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    store.catalog_registry_remove(URL).unwrap();
    store
        .catalog_registry_add(
            URL,
            &["@example".into(), "@cortexkit".into()],
            false,
            "test-registry-1",
            status_key["public_key_hex"].as_str().unwrap(),
            clock(),
        )
        .unwrap();
    let url = f.registry.url.clone();
    let root = statements["keys"]["root"]["public_key_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    f.tools.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let client = RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE);
        let mut trust =
            CatalogTrust::with_client(store, scope, client)?.with_test_root(root.clone());
        trust.clock = clock;
        Ok(trust)
    });
    f.registry.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{
        "public_key":publisher["public_key_hex"],"fingerprint":publisher["fingerprint"],
        "valid_from":cert["statement"]["valid_from"],"valid_until":cert["statement"]["valid_until"],
        "revocation":null,"rotation":null,"cert":cert,
    }]}).to_string()));
    let feed = Reply::bytes(
        json!({"schema":"ck-status-feed/v1","scope":"cortexkit","feed_seq":0,"records":[]})
            .to_string(),
    );
    f.registry
        .serve("/v1/scopes/cortexkit/status", feed.clone());
    f.registry
        .serve("/v1/scopes/cortexkit/status?after=0", feed);

    let records = vectors("record");
    let template = &records["packages"]["skill"];
    let mut manifest: Value =
        serde_json::from_str(template["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(FIRST_PARTY);
    manifest["body"]["scripts"] = json!([]);
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| file["path"] == "SKILL.md");
    if dependency {
        manifest["requires"]["packages"] = json!({(NAME):"^1.0.0"});
    }
    let manifest = manifest.to_string();
    let body = template["members"][1]["content"].as_str().unwrap();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("SKILL.md", body.as_bytes()),
    ])
    .unwrap();
    let mut record = records["valid"][0]["record"].clone();
    record["name"] = json!(FIRST_PARTY);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(FIRST_PARTY);
    status["publisher_key"] = publisher["fingerprint"].clone();
    status["archive_sha256"] = record["archive_sha256"].clone();
    let signed_record = signed(record.clone(), publisher);
    f.registry.serve("/v1/packages/cortexkit/alpha-skill", Reply::bytes(json!({"name":FIRST_PARTY,"versions":[{
        "version":"1.0.0","record":record,"signature":signed_record["signature"],"status":signed(status,status_key)
    }]}).to_string()));
    f.registry.serve(
        "/v1/packages/cortexkit/alpha-skill/1.0.0/ck.json",
        Reply::bytes(manifest),
    );
    f.registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
}

async fn app(f: &Fixture, method: &str, params: Value) -> HandlerOutcome {
    f.op(Principal::Direct, method, params).await
}

async fn flow_scoped(f: &Fixture, method: &str, params: Value) -> HandlerOutcome {
    let key = (134, 1);
    f.tools.handler.route_admissions().insert(
        key,
        crate::RouteAdmission::from_bind(
            Some(Principal::Direct),
            Some(&crate::tests::flow_stamp(Some("catalog-flow"))),
        ),
    );
    f.tools
        .handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            key,
        )
        .await
}

fn record(
    case: &str,
    method: &str,
    params: &Value,
    outcome: HandlerOutcome,
    records: &mut Vec<String>,
) -> Value {
    let request = json!({"method":method,"params":params}).to_string();
    let (kind, reply) = match outcome {
        HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
        other => ("error", refusal(other).to_string()),
    };
    let value: Value = serde_json::from_str(&reply).unwrap();
    let reply = if method == TRUST_PUBLISHER && kind == "response" {
        // The persisted trust id is randomly allocated. Normalize only that id.
        let id = value["result"]["id"].as_str().unwrap();
        assert!(id.starts_with("pg_") && id.len() == 35);
        reply.replace(id, "pg_<generated>")
    } else {
        reply
    };
    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
        json!(case),
        json!(request),
        json!(kind),
        json!(reply)
    ));
    value
}

#[tokio::test]
async fn catalog_app_install_records_match_published_files() {
    let mut records = Vec::new();
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    serve_first_party(&mut f, false);

    let direct = install_args(ALFONSO, FIRST_PARTY, "first-party");
    let installed = record(
        "direct_install",
        APP_INSTALL,
        &direct,
        app(&f, APP_INSTALL, direct.clone()).await,
        &mut records,
    );
    assert_eq!(installed["result"]["state"], "installed", "{installed}");
    assert_eq!(installed["result"]["package"], FIRST_PARTY);
    assert_eq!(installed["result"]["version"], "1.0.0");
    assert!(f.store().publisher_grants().unwrap().is_empty());
    let generation = f
        .store()
        .catalog_generation(installed["result"]["generation"].as_str().unwrap(), ALFONSO)
        .unwrap();
    assert_eq!(generation.installed_by.as_deref(), Some("person"));
    assert_eq!(generation.card_id, None);
    assert!(generation.publisher_facts[0].first_party);
    assert_eq!(f.store().catalog_pins(ALFONSO).unwrap(), generation.closure);
    let retried = record(
        "install_replayed",
        APP_INSTALL,
        &direct,
        app(&f, APP_INSTALL, direct.clone()).await,
        &mut records,
    );
    assert_eq!(retried, installed);
    assert_eq!(
        f.store().catalog_agent_generations(ALFONSO).unwrap().len(),
        1
    );

    let external = install_args(ALFONSO, NAME, "third-party");
    let refused = record(
        "publisher_not_trusted",
        APP_INSTALL,
        &external,
        app(&f, APP_INSTALL, external.clone()).await,
        &mut records,
    );
    assert_eq!(refused["code"], "publisher_not_trusted");
    assert_eq!(
        refused["detail"]["publisher"],
        json!({"scope":"@example","fingerprint":fingerprint()})
    );
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    assert!(f.store().publisher_grants().unwrap().is_empty());
    assert_eq!(f.store().catalog_pins(ALFONSO).unwrap().len(), 1);

    let trust = trust_args(ALFONSO, "third-party");
    let trusted = record(
        "trust_publisher",
        TRUST_PUBLISHER,
        &trust,
        app(&f, TRUST_PUBLISHER, trust.clone()).await,
        &mut records,
    );
    assert_eq!(trusted["result"]["operation"], "install", "{trusted}");
    let replayed = record(
        "trust_replayed",
        TRUST_PUBLISHER,
        &trust,
        app(&f, TRUST_PUBLISHER, trust.clone()).await,
        &mut records,
    );
    assert_eq!(trusted, replayed);
    assert_eq!(
        f.store().publisher_grants().unwrap()[0].ceiling,
        ["cap/example.read@1"]
    );
    assert_eq!(f.store().catalog_audit().unwrap().len(), 1);

    let now_installed = record(
        "install_after_trust",
        APP_INSTALL,
        &external,
        app(&f, APP_INSTALL, external.clone()).await,
        &mut records,
    );
    assert_eq!(
        now_installed["result"]["state"], "installed",
        "{now_installed}"
    );
    assert_eq!(f.store().catalog_pins(ALFONSO).unwrap().len(), 2);
    let scoped = record(
        "flow_scope_refusal",
        APP_INSTALL,
        &direct,
        flow_scoped(&f, APP_INSTALL, direct.clone()).await,
        &mut records,
    );
    assert_eq!(scoped["code"], "flow_scope_not_admitted");
    assert_eq!(
        error_code(flow_scoped(&f, TRUST_PUBLISHER, trust).await),
        "flow_scope_not_admitted"
    );
    {
        let prompts = confirm.calls.lock().unwrap();
        assert_eq!(
            prompts.iter().map(|p| p.0.as_deref()).collect::<Vec<_>>(),
            [Some(APP_INSTALL), None, Some(APP_INSTALL)]
        );
        assert!(prompts[0].1.contains("Catalog Alfonso") && prompts[0].1.contains(FIRST_PARTY));
    }

    let mut f = Fixture::flow().await;
    let confirm = configure_app(&mut f);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_proof_case("card_facts_pass_through")["reply"].clone();
    let flow = install_args(ALFONSO, FLOW_NAME, "flow-facts");
    let needs_card = record(
        "needs_card",
        APP_INSTALL,
        &flow,
        app(&f, APP_INSTALL, flow.clone()).await,
        &mut records,
    );
    assert_eq!(needs_card["code"], "app_install_needs_card", "{needs_card}");
    assert_eq!(
        needs_card["detail"]["modules"],
        json!([crate::WRITER_MODULE])
    );
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert_eq!(f.cingulate.card_count(), 0);
    published_file("catalog-app-install-v1", "records.json", records);
}

#[tokio::test]
async fn catalog_app_install_checks_dependencies_and_refuses_picks() {
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    serve_first_party(&mut f, true);
    let refused = refusal(
        app(
            &f,
            APP_INSTALL,
            install_args(ALFONSO, FIRST_PARTY, "untrusted-dependency"),
        )
        .await,
    );
    assert_eq!(refused["code"], "publisher_not_trusted", "{refused}");
    assert_eq!(refused["detail"]["publisher"]["fingerprint"], fingerprint());
    assert!(confirm.calls.lock().unwrap().is_empty());

    enable_card_picks(&f);
    let refused = refusal(app(&f, APP_INSTALL, install_args(ALFONSO, FIRST_PARTY, "picks")).await);
    assert_eq!(refused["code"], "app_install_needs_card", "{refused}");
    assert_eq!(refused["detail"]["modules"], json!([crate::WRITER_MODULE]));
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
}

#[tokio::test]
async fn catalog_app_install_trust_requires_current_same_agent_evidence() {
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    let request = install_args(ALFONSO, NAME, "evidence");
    assert_eq!(
        error_code(app(&f, APP_INSTALL, request.clone()).await),
        "publisher_not_trusted"
    );
    assert_eq!(
        error_code(
            app(
                &f,
                TRUST_PUBLISHER,
                trust_args(&f.tools.agents[0], "evidence")
            )
            .await
        ),
        "manifest_unavailable"
    );
    assert_eq!(
        error_code(
            app(
                &f,
                APP_INSTALL,
                install_args(&f.tools.agents[0], NAME, "evidence")
            )
            .await
        ),
        "request_key_conflict"
    );
    let mut different_version = request.clone();
    different_version["version"] = json!("2.0.0");
    assert_eq!(
        error_code(app(&f, APP_INSTALL, different_version).await),
        "request_key_conflict"
    );
    f.tools.handler.clock = || clock() + APP_PLAN_TTL_MS;
    assert_eq!(
        error_code(app(&f, TRUST_PUBLISHER, trust_args(ALFONSO, "evidence")).await),
        "plan_stale"
    );
    f.tools.handler.clock = clock;
    let store = f.store();
    let pin = removal_fixture_pin(&store, "@example/unrelated-skill", "1.1.0", true, &[]);
    store
        .with_principal("direct")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: ALFONSO.into(),
                pins: vec![pin],
                request_key: None,
            },
            clock(),
        )
        .unwrap();
    assert_eq!(
        error_code(app(&f, TRUST_PUBLISHER, trust_args(ALFONSO, "evidence")).await),
        "plan_stale"
    );
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(store.publisher_grants().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_app_install_requires_direct_approval_and_never_uses_install_trust_for_upgrades() {
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    let target = &f.tools.agents[0];
    let request = install_args(target, NAME, "install-skill");
    let module: Principal =
        serde_json::from_value(json!({"kind":"reserved","module_id":"prefrontal"})).unwrap();
    for (method, params) in [
        (APP_INSTALL, request.clone()),
        (TRUST_PUBLISHER, trust_args(target, "install-skill")),
    ] {
        assert_eq!(
            error_code(f.op(module.clone(), method, params).await),
            "write_not_permitted"
        );
    }
    f.grant();
    confirm.decline.store(true, Ordering::SeqCst);
    assert_eq!(
        error_code(app(&f, APP_INSTALL, request.clone()).await),
        "operator_declined"
    );
    assert!(f.store().catalog_pins(target).unwrap().is_empty());
    confirm.decline.store(false, Ordering::SeqCst);
    assert_eq!(
        result(app(&f, APP_INSTALL, request).await)["state"],
        "installed"
    );
    let v2 = script_free_version(&f.registry, "1.1.0");
    let v1 = script_free_version(&f.registry, "1.0.0");
    f.registry.serve(
        "/v1/packages/example/hello-skill",
        Reply::bytes(json!({"name":NAME,"versions":[v1, v2]}).to_string()),
    );
    let mut upgrade = install_args(target, NAME, "not-an-upgrade");
    upgrade["version"] = json!("1.1.0");
    let code = error_code(app(&f, APP_INSTALL, upgrade).await);
    assert_eq!(code, "operation_not_yet_supported");
    assert_eq!(
        f.store()
            .catalog_pins(target)
            .unwrap()
            .iter()
            .map(|p: &CatalogPin| p.version.as_str())
            .collect::<Vec<_>>(),
        ["1.0.0"]
    );
    assert_eq!(confirm.calls.lock().unwrap().len(), 2);
}
