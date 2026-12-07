use super::*;
use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
use crate::catalog_app_install::{APP_INSTALL, TRUST_PUBLISHER};
use crate::served_vectors::{published_file, refusal};
use entorhinal_catalog::{archive, sha256_hex};
use entorhinal_core::catalog_agent::{CatalogPin, PinWriteRequest, APP_PLAN_TTL_MS};
use subc_client_rs::{HandlerOutcome, ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

#[path = "../catalog_hire/tests.rs"]
mod hire;

const FIRST_PARTY: &str = "@cortexkit/alpha-skill";
const ALFONSO: &str = "agent_a1f00001";
const APPROVE_REVIEW_WITH_PICKS: &str = "catalog.app_install_review_presence";

#[derive(Default)]
struct AppConfirmation {
    calls: Mutex<Vec<(Option<String>, String, RouteKey)>>,
    refusal: Mutex<Option<OperatorConfirmError>>,
}

impl AppConfirmation {
    fn answer(
        &self,
        summary: &str,
        route: RouteKey,
        operation: Option<&str>,
    ) -> Result<(), OperatorConfirmError> {
        self.calls
            .lock()
            .unwrap()
            .push((operation.map(str::to_owned), summary.into(), route));
        self.refusal.lock().unwrap().map_or(Ok(()), Err)
    }
}

#[async_trait]
impl OperatorConfirmer for AppConfirmation {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.answer(summary, route, None)
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        op: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.answer(summary, route, Some(op))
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

fn configure_first_party(f: &mut Fixture) {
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
}

fn serve_first_party(f: &mut Fixture, dependency: bool) {
    configure_first_party(f);
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let status_key = &statements["keys"]["registry_status"][0];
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

    published_file("catalog-app-install-v1", "records.json", records);
}

#[tokio::test]
async fn catalog_app_install_checks_dependencies_before_review() {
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
    assert_eq!(refused["code"], "publisher_not_trusted", "{refused}");
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
}

#[tokio::test]
async fn catalog_app_install_phone_confirmation_is_bound_and_unavailability_refuses() {
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    serve_first_party(&mut f, false);
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::PresenceUnavailable);

    let handler = &f.tools.handler;
    let handle = RouteHandle::detached(47, 6);
    handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum")),
        )
        .await;
    let key = crate::route_key(&handle);
    let install = |params| async move {
        handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":APP_INSTALL,"params":params})).unwrap(),
                key,
            )
            .await
    };

    assert_eq!(
        error_code(install(install_args(ALFONSO, FIRST_PARTY, "phone-install")).await),
        "operator_presence_unavailable"
    );
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);

    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let input = install_args(ALFONSO, FIRST_PARTY, "phone-review");
    let review = result(install(input.clone()).await);
    assert_eq!(review["state"], "review");
    assert_eq!(review["presence"], true);
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    let selections = &card_picks_case("approve_answer")["request"]["selections"];
    let approve = approve_args(&input, &review, Some(selections));
    assert_eq!(
        error_code(install(approve).await),
        "operator_presence_unavailable"
    );
    assert_eq!(
        confirm
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(op, _, route)| (op.as_deref(), *route))
            .collect::<Vec<_>>(),
        [
            (Some(APP_INSTALL), key),
            (Some(APPROVE_REVIEW_WITH_PICKS), key)
        ]
    );
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(ALFONSO)
        .unwrap()
        .is_empty());
}

fn assert_review_id(id: &Value) -> &str {
    let id = id.as_str().unwrap();
    assert!(
        id.strip_prefix("review-").is_some_and(|suffix| {
            suffix.len() == 32
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }),
        "not a review id: {id}"
    );
    id
}

fn publish_review(directory: &str, file: &str, records: Vec<String>, ids: &[&Value]) {
    let normalized = ids.iter().enumerate().fold(records, |records, (i, id)| {
        let id = assert_review_id(id);
        records
            .into_iter()
            .map(|record| record.replace(id, &format!("review-{:032x}", i + 1)))
            .collect()
    });
    published_file(directory, file, normalized);
}

fn approve_args(input: &Value, review: &Value, selections: Option<&Value>) -> Value {
    let mut input = input.clone();
    input["approve"] = json!({"review_digest":review["review_digest"]});
    if let Some(selections) = selections {
        input["approve"]["selections"] = selections.clone();
    }
    input
}

async fn review_status(f: &Fixture, reviewer: &str, id: &Value) -> Value {
    result(
        f.op(
            crate::tests::reserved(reviewer),
            crate::catalog_card_status::METHOD,
            json!({"card_id":id}),
        )
        .await,
    )
}

#[tokio::test]
async fn catalog_app_install_review_first_press_does_not_install_and_approve_writes() {
    let mut f = Fixture::flow().await;
    let confirm = configure_app(&mut f);
    f.grant_for(
        entorhinal_core::catalog_grants::Operation::Install,
        ALFONSO,
        vec!["cap/example.read@1".into()],
    );
    let check = card_proof_case("card_facts_pass_through")["reply"].clone();
    *f.consumers.consumer.check_reply.lock().unwrap() = check.clone();
    let flow = install_args(ALFONSO, FLOW_NAME, "flow-facts");
    let mut records = Vec::new();
    let review = record(
        "review",
        APP_INSTALL,
        &flow,
        app(&f, APP_INSTALL, flow.clone()).await,
        &mut records,
    );
    assert_eq!(review["result"]["state"], "review", "{review}");
    let review = &review["result"];
    let id = &review["review_id"];
    assert_eq!(
        review["subject"],
        json!({"name":FLOW_NAME,"version":"1.0.0","kind":"flow"})
    );
    assert_eq!(
        review["sections"],
        json!([{"label":"Flows (prefrontal)","value":check["card_section"]}])
    );
    assert_eq!(review["presence"], false);
    assert!(review.get("picks").is_none());
    assert_eq!(result(app(&f, APP_INSTALL, flow.clone()).await), *review);
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(ALFONSO)
        .unwrap()
        .is_empty());
    assert_eq!(f.cingulate.card_count(), 0);
    assert_eq!(review_status(&f, "basal", id).await["state"], "pending");
    publish_review("catalog-app-install-v1", "review.json", records, &[id]);

    let approve = approve_args(&flow, review, None);
    let mut records = Vec::new();
    let installed = record(
        "approve_installed",
        APP_INSTALL,
        &approve,
        app(&f, APP_INSTALL, approve.clone()).await,
        &mut records,
    );
    let installed = &installed["result"];
    assert_eq!(installed["state"], "installed", "{installed}");
    let generation = f
        .store()
        .catalog_generation(installed["generation"].as_str().unwrap(), ALFONSO)
        .unwrap();
    assert_eq!(generation.installed_by.as_deref(), Some("person"));
    assert_eq!(generation.card_id.as_deref(), Some(assert_review_id(id)));
    assert_eq!(f.store().catalog_pins(ALFONSO).unwrap(), generation.closure);
    let status = review_status(&f, "basal", id).await;
    assert_eq!(status["state"], "approved");
    assert_eq!(status["facts"]["prefrontal"], check["card_facts"]);
    assert_eq!(result(app(&f, APP_INSTALL, approve).await), *installed);
    assert_eq!(result(app(&f, APP_INSTALL, flow).await), *installed);
    assert_eq!(
        confirm
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0.as_deref())
            .collect::<Vec<_>>(),
        [Some(APP_INSTALL)]
    );
    publish_review(
        "catalog-app-install-v1",
        "approve-installed.json",
        records,
        &[],
    );
}

#[tokio::test]
async fn catalog_app_install_review_shows_basal_flow_section() {
    struct BasalFlowConsumer(Arc<FakeConsumers>);

    #[async_trait]
    impl ConsumerDiscovery for BasalFlowConsumer {
        async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
            let mut supervisor = self.0.supervisor_list().await?;
            supervisor.modules[0].module_id = "basal".into();
            Ok(supervisor)
        }

        async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
            let mut catalog = self.0.catalog_list().await?;
            catalog.modules[0].module_id = "basal".into();
            Ok(catalog)
        }

        async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
            assert_eq!(module, "basal");
            self.0.open(crate::WRITER_MODULE).await
        }
    }

    let mut f = Fixture::flow().await;
    configure_app(&mut f);
    f.grant_for(
        entorhinal_core::catalog_grants::Operation::Install,
        ALFONSO,
        vec!["cap/example.read@1".into()],
    );
    // Basal's single-flow flow.card_preview reply is wrapped as a successful
    // catalog_consumer.check reply by the stand-in consumer.
    let mut check: Value = serde_json::from_str(include_str!("basal-flow-preview.json")).unwrap();
    check["ok"] = json!(true);
    *f.consumers.consumer.check_reply.lock().unwrap() = check.clone();
    f.tools.handler.catalog_agent.consumers = Arc::new(BasalFlowConsumer(f.consumers.clone()));

    let input = install_args(ALFONSO, FLOW_NAME, "review-basal");
    let mut records = Vec::new();
    let review = record(
        "review_basal",
        APP_INSTALL,
        &input,
        app(&f, APP_INSTALL, input.clone()).await,
        &mut records,
    );
    let review = &review["result"];
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["sections"],
        json!([{"label":"Flows (basal)","value":check["card_section"]}])
    );
    publish_review(
        "catalog-app-install-v1",
        "review-basal.json",
        records,
        &[&review["review_id"]],
    );
}

#[tokio::test]
async fn catalog_app_install_review_connect_needs_match_published_files() {
    let mut f = Fixture::new().await;
    configure_app(&mut f);
    serve_first_party(&mut f, false);
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok": true, "card_section": "First consumer review.",
        "needs": [{"provider":"google"}, {"provider":"google"}],
    });
    let extra_reply = json!({
        "ok": true, "card_section": "Second consumer review.",
        "needs": [{"provider":"notion"}, {"provider":"google"}],
    });
    let extra = Arc::new(FakeConsumer {
        folder: f.consumers.consumer.folder.clone(),
        check_reply: Mutex::new(extra_reply.clone()),
        ready: AtomicBool::new(true),
        prefetch_refusals: Mutex::default(),
        calls: Mutex::default(),
    });
    *f.consumers.extra.lock().unwrap() = Some(extra.clone());

    let mut records = Vec::new();
    let input = install_args(ALFONSO, FIRST_PARTY, "review-connect");
    let review = record(
        "review_connect",
        APP_INSTALL,
        &input,
        app(&f, APP_INSTALL, input.clone()).await,
        &mut records,
    );
    let review = &review["result"];
    assert_eq!(review["state"], "review", "needs alone must offer a review");
    let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
    assert_eq!(
        review["needs"],
        json!([
            {"provider":"google", "consumer":crate::WRITER_MODULE, "connect_ref":connect_ref},
            {"provider":"google", "consumer":"zeta", "connect_ref":connect_ref},
            {"provider":"notion", "consumer":"zeta", "connect_ref":connect_ref},
        ])
    );
    assert_eq!(result(app(&f, APP_INSTALL, input).await), *review);

    let requests: Vec<_> = [
        (crate::WRITER_MODULE, &f.consumers.consumer),
        ("zeta", &extra),
    ]
    .into_iter()
    .map(|(module, consumer)| {
        let calls = consumer.calls.lock().unwrap();
        let [(method, args)] = calls.as_slice() else {
            panic!("expected one check through replay for {module}, got {calls:?}");
        };
        assert_eq!(method, "catalog_consumer.check");
        assert_eq!(args["connect_ref"], connect_ref);
        assert!(!args.as_object().unwrap().contains_key("install_id"));
        let mut params = args.clone();
        params["connect_ref"] = json!("00000000000000000000000000000001");
        json!({
            "consumer_module":module, "declared_capability":catalog_consumer::SKILL,
            "method":method, "params":params,
            "reply":consumer.check_reply.lock().unwrap().clone(),
        })
    })
    .collect();
    let another = install_args(ALFONSO, FIRST_PARTY, "review-connect-new-key");
    let another = result(app(&f, APP_INSTALL, another).await);
    assert_ne!(
        assert_connect_ref(&another["needs"][0]["connect_ref"]),
        connect_ref
    );
    assert_eq!(another["review_digest"], review["review_digest"]);

    // Connecting can clear the consumer's needs without changing the approval.
    for consumer in [&f.consumers.consumer, &extra] {
        consumer
            .check_reply
            .lock()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("needs");
    }
    let approval = approve_args(
        &install_args(ALFONSO, FIRST_PARTY, "review-connect"),
        review,
        None,
    );
    let installed = result(app(&f, APP_INSTALL, approval).await);
    assert_eq!(installed["state"], "installed");
    assert!(!installed.to_string().contains(connect_ref));
    for consumer in [&f.consumers.consumer, &extra] {
        let calls = consumer.calls.lock().unwrap();
        let (_, recheck) = calls
            .iter()
            .rfind(|(method, _)| method == "catalog_consumer.check")
            .unwrap();
        assert_eq!(recheck["connect_ref"], connect_ref);
        for (_, params) in calls
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.prefetch")
        {
            assert!(!params.as_object().unwrap().contains_key("connect_ref"));
        }
    }

    for record in &mut records {
        *record = record.replace(connect_ref, "00000000000000000000000000000001");
    }
    publish_review(
        "catalog-app-install-v1",
        "review-connect.json",
        records,
        &[&review["review_id"]],
    );
    published_file(
        "catalog-consumer-v1",
        "check-review-connect.json",
        vec![serde_json::to_string_pretty(&json!({"requests":requests})).unwrap()],
    );
}

fn assert_connect_ref(value: &Value) -> &str {
    let value = value.as_str().expect("check must carry a connect_ref");
    assert_eq!(value.len(), 32);
    assert!(value
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    value
}

#[tokio::test]
async fn catalog_app_install_review_changed_replaces_the_offer() {
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    serve_first_party(&mut f, false);
    enable_card_picks(&f);
    let input = install_args(ALFONSO, FIRST_PARTY, "changing-review");
    let original = result(app(&f, APP_INSTALL, input.clone()).await);
    let original_id = &original["review_id"];
    assert_review_id(original_id);
    let mut check = f.consumers.consumer.check_reply.lock().unwrap().clone();
    check.as_object_mut().unwrap().remove("card_picks");
    check.as_object_mut().unwrap().remove("card_facts");
    *f.consumers.consumer.check_reply.lock().unwrap() = check;
    f.tools.handler.clock = || clock() + 100;

    let approve = approve_args(&input, &original, None);
    let mut records = Vec::new();
    let refusal = record(
        "review_changed",
        APP_INSTALL,
        &approve,
        app(&f, APP_INSTALL, approve.clone()).await,
        &mut records,
    );
    assert_eq!(refusal["code"], "review_changed", "{refusal}");
    let refreshed = &refusal["detail"];
    let refreshed_id = &refreshed["review_id"];
    assert_ne!(original_id, refreshed_id);
    assert_ne!(original["review_digest"], refreshed["review_digest"]);
    assert_eq!(refreshed["presence"], false);
    {
        let calls = f.consumers.consumer.calls.lock().unwrap();
        let refs: Vec<_> = calls
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.check")
            .map(|(_, params)| assert_connect_ref(&params["connect_ref"]))
            .collect();
        assert_eq!(refs.len(), 2);
        assert_eq!(
            refs[0], refs[1],
            "replacement review must reuse the first check's ref"
        );
    }
    assert_eq!(
        result(app(&f, APP_INSTALL, input.clone()).await),
        *refreshed
    );
    assert_eq!(
        review_status(&f, "prefrontal", original_id).await["state"],
        "pending"
    );
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert_eq!(
        f.store()
            .catalog_review(assert_review_id(original_id))
            .unwrap()
            .unwrap()
            .expires_at_ms,
        f.store()
            .catalog_review(assert_review_id(refreshed_id))
            .unwrap()
            .unwrap()
            .expires_at_ms
    );
    publish_review(
        "catalog-app-install-v1",
        "review-changed.json",
        records,
        &[refreshed_id],
    );

    let approve = approve_args(&input, refreshed, None);
    assert_eq!(
        result(app(&f, APP_INSTALL, approve).await)["state"],
        "installed"
    );
    assert_eq!(
        review_status(&f, "prefrontal", refreshed_id).await["state"],
        "approved"
    );
    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    assert_eq!(
        review_status(&f, "prefrontal", original_id).await["state"],
        "expired"
    );
    assert_eq!(
        review_status(&f, "prefrontal", refreshed_id).await["state"],
        "approved"
    );
}

#[tokio::test]
async fn catalog_app_install_review_picks_presence_and_status_vectors() {
    const STATUS: &str = crate::catalog_card_status::METHOD;
    let mut f = Fixture::new().await;
    let confirm = configure_app(&mut f);
    serve_first_party(&mut f, false);
    // The app talks to the daemon, not Cingulate, for this confirmation.
    let check = &card_picks_case("check_answer_with_picks")["reply"];
    *f.consumers.consumer.check_reply.lock().unwrap() = check.clone();
    let input = install_args(ALFONSO, FIRST_PARTY, "review-picks");
    let unused_input = install_args(ALFONSO, FIRST_PARTY, "review-unused");
    let selections = &card_picks_case("approve_answer")["request"]["selections"];
    let never_offered = approve_args(
        &input,
        &json!({"review_digest":"unoffered"}),
        Some(selections),
    );
    assert_eq!(
        error_code(app(&f, APP_INSTALL, never_offered).await),
        "review_expired"
    );

    let mut records = Vec::new();
    let review = record(
        "review_picks",
        APP_INSTALL,
        &input,
        app(&f, APP_INSTALL, input.clone()).await,
        &mut records,
    )["result"]
        .clone();
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["sections"],
        json!([{"label":"Skills (prefrontal)","value":check["card_section"]}])
    );
    let id = &review["review_id"];
    let unused = result(app(&f, APP_INSTALL, unused_input.clone()).await);
    let unused_id = &unused["review_id"];
    assert_ne!(id, unused_id);
    assert_eq!(review["presence"], true);
    assert_eq!(
        review["picks"],
        card_picks_case("served_card")["reply"]["card_picks"]
    );
    publish_review(
        "catalog-app-install-v1",
        "review-picks.json",
        records,
        &[id],
    );
    let picks_digest = &card_picks_case("served_card")["reply"]["picks_digest"];
    let status_input = json!({"card_id":id});
    let mut status_records = Vec::new();
    let pending = record(
        "review_pending",
        STATUS,
        &status_input,
        f.op(
            crate::tests::reserved("prefrontal"),
            STATUS,
            status_input.clone(),
        )
        .await,
        &mut status_records,
    );
    assert_eq!(pending["result"]["state"], "pending");
    assert_eq!(pending["result"]["picks_digest"], *picks_digest);
    assert!(pending["result"].get("selections").is_none());

    let invalid = approve_args(
        &input,
        &review,
        Some(&json!({"calendar":["not-offered"],"digest":["room-updates"]})),
    );
    let mut records = Vec::new();
    let refused = record(
        "pick_invalid",
        APP_INSTALL,
        &invalid,
        app(&f, APP_INSTALL, invalid.clone()).await,
        &mut records,
    );
    assert_eq!(refused["code"], "pick_invalid");
    assert_eq!(refused["detail"]["section"], "calendar");
    assert!(confirm.calls.lock().unwrap().is_empty());
    publish_review(
        "catalog-app-install-v1",
        "selection-refused.json",
        records,
        &[],
    );

    assert!(!crate::manifest()
        .confirm_operations
        .unwrap()
        .contains(&APPROVE_REVIEW_WITH_PICKS.into()));
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
    let approve = approve_args(&input, &review, Some(selections));
    let mut records = Vec::new();
    let declined = record(
        "presence_declined",
        APP_INSTALL,
        &approve,
        app(&f, APP_INSTALL, approve.clone()).await,
        &mut records,
    );
    assert_eq!(declined["code"], "operator_declined");
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert_eq!(
        review_status(&f, "prefrontal", id).await["state"],
        "pending"
    );
    publish_review(
        "catalog-app-install-v1",
        "presence-required.json",
        records,
        &[],
    );

    *confirm.refusal.lock().unwrap() = None;
    assert_eq!(
        result(app(&f, APP_INSTALL, approve).await)["state"],
        "installed"
    );
    assert_eq!(
        confirm
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0.as_deref())
            .collect::<Vec<_>>(),
        [Some(APPROVE_REVIEW_WITH_PICKS); 2]
    );
    let approved = record(
        "review_approved",
        STATUS,
        &status_input,
        f.op(
            crate::tests::reserved("prefrontal"),
            STATUS,
            status_input.clone(),
        )
        .await,
        &mut status_records,
    );
    assert_eq!(approved["result"]["state"], "approved");
    assert_eq!(approved["result"]["answered_at_ms"], clock());
    assert_eq!(approved["result"]["picks_digest"], *picks_digest);
    assert_eq!(
        approved["result"]["selections"],
        json!({"prefrontal":selections})
    );
    let for_basal = review_status(&f, "basal", id).await;
    assert_eq!(for_basal["state"], "approved");
    assert_eq!(for_basal["facts"], approved["result"]["facts"]);
    assert!(for_basal.get("picks_digest").is_none() && for_basal.get("selections").is_none());

    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let params = json!({"card_id":unused_id});
    let expired = record(
        "review_expired",
        STATUS,
        &params,
        f.op(crate::tests::reserved("prefrontal"), STATUS, params.clone())
            .await,
        &mut status_records,
    );
    assert_eq!(expired["result"]["state"], "expired");
    assert!(expired["result"].get("answered_at_ms").is_none());
    publish_review(
        "catalog-card-status-v1",
        "reviews.json",
        status_records,
        &[id, unused_id],
    );
    let approve = approve_args(&unused_input, &unused, Some(selections));
    let mut records = Vec::new();
    let replied = record(
        "review_expired",
        APP_INSTALL,
        &approve,
        app(&f, APP_INSTALL, approve.clone()).await,
        &mut records,
    );
    assert_eq!(replied["code"], "review_expired");
    publish_review(
        "catalog-app-install-v1",
        "review-expired.json",
        records,
        &[],
    );
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_app_install_review_expiring_during_confirmation_writes_nothing() {
    use std::sync::atomic::AtomicI64;

    static NOW: AtomicI64 = AtomicI64::new(0);
    struct SlowApproval;
    #[async_trait]
    impl OperatorConfirmer for SlowApproval {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            NOW.fetch_add(crate::consent::CARD_LIFETIME_MS, Ordering::SeqCst);
            Ok(())
        }
    }

    NOW.store(clock(), Ordering::SeqCst);
    let mut f = Fixture::new().await;
    configure_app(&mut f);
    f.tools.handler.operator_confirmer = Arc::new(SlowApproval);
    f.tools.handler.clock = || NOW.load(Ordering::SeqCst);
    serve_first_party(&mut f, false);
    enable_card_picks(&f);
    let input = install_args(ALFONSO, FIRST_PARTY, "expires-at-prompt");
    let review = result(app(&f, APP_INSTALL, input.clone()).await);
    let selections = &card_picks_case("approve_answer")["request"]["selections"];
    let approve = approve_args(&input, &review, Some(selections));
    assert_eq!(
        error_code(app(&f, APP_INSTALL, approve).await),
        "review_expired"
    );
    assert_eq!(
        NOW.load(Ordering::SeqCst),
        clock() + crate::consent::CARD_LIFETIME_MS
    );
    assert_eq!(
        review_status(&f, "prefrontal", &review["review_id"]).await["state"],
        "expired"
    );
    assert!(f.store().catalog_pins(ALFONSO).unwrap().is_empty());
    assert!(f
        .store()
        .catalog_agent_generations(ALFONSO)
        .unwrap()
        .is_empty());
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
async fn catalog_app_install_rejects_executive_approval_and_never_uses_install_trust_for_upgrades()
{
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
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
    assert_eq!(
        error_code(app(&f, APP_INSTALL, request.clone()).await),
        "operator_declined"
    );
    assert!(f.store().catalog_pins(target).unwrap().is_empty());
    *confirm.refusal.lock().unwrap() = None;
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
