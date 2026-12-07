use super::*;
use crate::catalog_hire::METHOD;
use entorhinal_core::catalog_agent::CatalogHireInstall;

#[path = "wire_refusals.rs"]
mod wire_refusals;

const PERSONA: &str = "@cortexkit/hire-persona";
const OUTSIDE: &str = "@example/hire-persona";
const AGENT: &str = "agent_5f00000000000001";
const OTHER: &str = "agent_5f00000000000002";

fn draw() -> Result<String, HandlerError> {
    Ok(AGENT.into())
}

fn expired_clock() -> i64 {
    clock() + crate::consent::CARD_LIFETIME_MS
}

fn serve_persona(f: &Fixture, name: &str, certified: bool) {
    let statements = vectors("statements");
    let records = vectors("record");
    let publisher = if certified {
        &statements["keys"]["cortexkit_publish"][0]
    } else {
        &records["keys"]["trusted"]
    };
    let status_key = &statements["keys"]["registry_status"][0];
    let prompt = b"You are a catalog hire.\n";
    let manifest = json!({
        "schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":"persona",
        "summary":"A persona for catalog hire tests", "license":"MIT",
        "source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":"PROMPT.md","sha256":sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
    })
    .to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    let mut record = records["valid"][0]["record"].clone();
    record["name"] = json!(name);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["publisher_key"] = publisher["fingerprint"].clone();
    status["archive_sha256"] = record["archive_sha256"].clone();
    let signed_record = signed(record.clone(), publisher);
    let lookup = format!("/v1/packages/{}", &name[1..]);
    f.registry.serve(&lookup, Reply::bytes(json!({"name":name,"versions":[{
        "version":"1.0.0","record":record,"signature":signed_record["signature"],"status":signed(status,status_key)
    }]}).to_string()));
    f.registry
        .serve(&format!("{lookup}/1.0.0/ck.json"), Reply::bytes(manifest));
    f.registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
}

async fn fixture() -> Fixture {
    let mut f = Fixture::new().await;
    configure_first_party(&mut f);
    serve_persona(&f, PERSONA, true);
    serve_persona(&f, OUTSIDE, false);
    f.tools.handler.agent_id_draw = draw;
    *f.consumers.capability.lock().unwrap() = catalog_consumer::PERSONA.into();
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Verified persona section"});
    f
}

async fn hire(f: &Fixture, method: &str, params: Value) -> HandlerOutcome {
    f.op(crate::tests::reserved("prefrontal"), method, params)
        .await
}

fn request(package: &str, key: &str, agent: Option<&str>) -> Value {
    let mut value = json!({"package":package,"project_id":"P","request_key":key});
    if let Some(agent) = agent {
        value["agent_id"] = json!(agent);
    }
    value
}

fn create(review: &Value, key: &str) -> Value {
    json!({"role":"hiree", "name":"Catalog hire", "tag":"test", "project_id":"P",
        "request_key":key, "install":{
            "ask_id":"hire-ask-123", "review_id":review["review_id"],
            "review_digest":review["review_digest"],
        },
    })
}

async fn offered(f: &Fixture, request: Value) -> Value {
    result(hire(f, METHOD, request).await)
}

#[tokio::test]
async fn catalog_hire_refused_install_creates_no_alfonso() {
    let f = fixture().await;
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let review = offered(&f, request(PERSONA, "prepare-picks", None)).await;
    let before = f.store().generation().unwrap();
    let create = create(&review, "create-without-required-picks");
    let outcome = hire(&f, "agent.create", create).await;
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
    assert_eq!(
        f.store().generation().unwrap(),
        before,
        "refusal must not journal any create"
    );
    assert_eq!(error_code(outcome), "pick_invalid");
    assert!(f.store().catalog_pins(AGENT).unwrap().is_empty());
}

#[tokio::test]
async fn catalog_hire_resumes_after_pin_write_failure() {
    let mut f = fixture().await;
    let review = offered(&f, request(PERSONA, "prepare-retry", None)).await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_hire_pins BEFORE INSERT ON catalog_pin BEGIN SELECT RAISE(ABORT,'test pin write failure'); END").unwrap();
    let input = create(&review, "create-retry");
    let generation = format!("generation:{}", CatalogHireInstall::plan_id("create-retry"));
    assert_eq!(
        error_code(hire(&f, "agent.create", input.clone()).await),
        "storage_error"
    );
    let store = f.store();
    let created = store.agent_row(AGENT).unwrap().unwrap();
    assert_eq!(created.request_key.as_deref(), Some("create-retry"));
    assert!(store.catalog_pins(AGENT).unwrap().is_empty());
    assert!(store.catalog_generation(&generation, AGENT).is_err());
    assert_eq!(
        review_status(&f, "prefrontal", &review["review_id"]).await["state"],
        "pending"
    );
    db.execute_batch("DROP TRIGGER fail_hire_pins").unwrap();
    f.tools.handler.clock = expired_clock;
    f.consumers.consumer.ready.store(false, Ordering::SeqCst);
    let mut changed_request = input.clone();
    changed_request["install"]["ask_id"] = json!("other-ask");
    assert_eq!(
        error_code(hire(&f, "agent.create", changed_request).await),
        "request_key_conflict"
    );
    let installed = result(hire(&f, "agent.create", input.clone()).await);
    assert_eq!(installed["install"]["state"], "installed");
    assert_eq!(installed["install"]["generation"], generation);
    assert_eq!(store.agent_row(AGENT).unwrap().unwrap(), created);
    let saved = store.catalog_generation(&generation, AGENT).unwrap();
    assert_ne!(saved.state, "ready");
    assert!(saved.error.is_some());
    assert_eq!(saved.installed_by.as_deref(), Some("hire"));
    assert_eq!(saved.card_id.as_deref(), Some("hire-ask-123"));
    assert_eq!(store.catalog_pins(AGENT).unwrap()[0].name, PERSONA);
    f.consumers.consumer.ready.store(true, Ordering::SeqCst);
    assert_eq!(result(hire(&f, "agent.create", input).await), installed);
    assert_eq!(
        store.catalog_generation(&generation, AGENT).unwrap().state,
        "ready"
    );
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.check")
            .count(),
        2
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.prefetch")
            .count(),
        2
    );
}

fn app_create(review: &Value, key: &str) -> Value {
    let mut input = create(review, key);
    let install = input["install"].as_object_mut().unwrap();
    install.remove("ask_id");
    install.insert("approval".into(), json!({"app":true}));
    input
}

fn assert_app_provenance(f: &Fixture, install: &Value, review: &Value) {
    let saved = f
        .store()
        .catalog_generation(
            install["generation"].as_str().unwrap(),
            review["agent_id"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(saved.installed_by.as_deref(), Some("person"));
    assert_eq!(saved.card_id.as_deref(), review["review_id"].as_str());
}

#[tokio::test]
async fn catalog_hire_review_connection_needs_reuse_the_reference_on_approval() {
    let f = fixture().await;
    let consumer = &f.consumers.consumer;
    *consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":"Persona review","needs":[{"provider":"google"}]
    });
    let prepare = request(PERSONA, "hire-connect", None);
    let review = offered(&f, prepare.clone()).await;
    let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
    assert_eq!(
        review["needs"],
        json!([{"provider":"google","consumer":crate::WRITER_MODULE,"connect_ref":connect_ref}])
    );
    assert_eq!(offered(&f, prepare).await, review);

    *consumer.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Persona review"});
    let created = result(
        hire(
            &f,
            "agent.create",
            app_create(&review, "hire-connect-create"),
        )
        .await,
    );
    assert_eq!(created["install"]["state"], "installed");
    assert_eq!(created["agent"]["agent_id"], review["agent_id"]);
    assert!(!created.to_string().contains(connect_ref));
    let calls = consumer.calls.lock().unwrap();
    let checks: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.check")
        .collect();
    assert_eq!(checks.len(), 2);
    assert!(checks
        .iter()
        .all(|(_, params)| params["connect_ref"] == connect_ref));
}

#[tokio::test]
async fn catalog_hire_app_approval_records_require_confirmation_for_picks() {
    let mut f = fixture().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let mut records = Vec::new();
    let prepare = request(PERSONA, "app-hire-prepare-picks", None);
    let review = record(
        "prepare_app_picks",
        METHOD,
        &prepare,
        hire(&f, METHOD, prepare.clone()).await,
        &mut records,
    )["result"]
        .clone();
    let mut input = app_create(&review, "app-hire-picks");
    input["install"]["selections"] =
        card_picks_case("approve_answer")["request"]["selections"].clone();
    let before = f.store().generation().unwrap();
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
    let decline = record(
        "app_picks_declined",
        "agent.create",
        &input,
        hire(&f, "agent.create", input.clone()).await,
        &mut records,
    );
    assert_eq!(decline["code"], "operator_declined");
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    assert_eq!(f.store().generation().unwrap(), before);
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
    assert!(f.store().catalog_pins(AGENT).unwrap().is_empty());
    assert!(f
        .store()
        .catalog_hire_install_request(
            "app-hire-picks",
            &entorhinal_core::catalog_agent::hire_args_digest(&input).unwrap(),
        )
        .unwrap()
        .is_none());

    *confirm.refusal.lock().unwrap() = None;
    let installed = record(
        "app_picks_installed",
        "agent.create",
        &input,
        hire(&f, "agent.create", input.clone()).await,
        &mut records,
    )["result"]
        .clone();
    assert_eq!(installed["install"]["state"], "installed");
    assert_app_provenance(&f, &installed["install"], &review);
    assert_eq!(result(hire(&f, "agent.create", input).await), installed);
    assert_eq!(
        confirm
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(op, summary, _)| (op.clone(), summary.clone()))
            .collect::<Vec<_>>(),
        vec![
            (
                Some(APPROVE_REVIEW_WITH_PICKS.into()),
                format!("Install {PERSONA} for Catalog hire"),
            );
            2
        ],
    );

    let mut f = fixture().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let prepare = request(PERSONA, "app-hire-prepare-no-picks", None);
    let no_picks = record(
        "prepare_app_no_picks",
        METHOD,
        &prepare,
        hire(&f, METHOD, prepare.clone()).await,
        &mut records,
    )["result"]
        .clone();
    let input = app_create(&no_picks, "app-hire-no-picks");
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
    let installed = record(
        "app_no_picks_installed",
        "agent.create",
        &input,
        hire(&f, "agent.create", input.clone()).await,
        &mut records,
    );
    assert_eq!(
        installed["result"]["install"]["state"], "installed",
        "{installed}"
    );
    assert_app_provenance(&f, &installed["result"]["install"], &no_picks);
    assert!(confirm.calls.lock().unwrap().is_empty());

    normalize_review_ids(&mut records, &[review, no_picks]);
    published_file("catalog-hire-v1", "app-approval.json", records);
}

#[tokio::test]
async fn catalog_hire_records_match_published_files() {
    let mut f = fixture().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let mut records = Vec::new();
    let first = request(PERSONA, "hire-prepare", None);
    assert_eq!(
        error_code(app(&f, METHOD, first.clone()).await),
        "caller_forbidden"
    );
    let shown = record(
        "prepare",
        METHOD,
        &first,
        hire(&f, METHOD, first.clone()).await,
        &mut records,
    )["result"]
        .clone();
    assert_eq!(shown["agent_id"], AGENT);
    assert_eq!(shown["subject"]["kind"], "persona");
    assert_eq!(offered(&f, first).await, shown);
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
    let reuse = request(PERSONA, "hire-prepare-reuse", Some(AGENT));
    let fresh = record(
        "prepare_reused_agent_id",
        METHOD,
        &reuse,
        hire(&f, METHOD, reuse.clone()).await,
        &mut records,
    )["result"]
        .clone();
    assert_ne!(fresh["review_id"], shown["review_id"]);
    assert_eq!(fresh["review_digest"], shown["review_digest"]);
    let mut input = create(&fresh, "hire-create");
    input["agent_id"] = json!(AGENT);
    input["install"]["selections"] =
        card_picks_case("approve_answer")["request"]["selections"].clone();
    let mut wrong_id = input.clone();
    wrong_id["agent_id"] = json!(OTHER);
    assert_eq!(
        error_code(hire(&f, "agent.create", wrong_id).await),
        "invalid_request"
    );
    assert_eq!(
        error_code(app(&f, "agent.create", input.clone()).await),
        "caller_forbidden"
    );
    let installed = record(
        "create_installed",
        "agent.create",
        &input,
        hire(&f, "agent.create", input.clone()).await,
        &mut records,
    );
    assert_eq!(installed["result"]["install"]["state"], "installed");
    assert_eq!(installed["result"]["agent"]["agent_id"], AGENT);
    assert!(
        confirm.calls.lock().unwrap().is_empty(),
        "the hire ask is the only approval"
    );
    assert!(f
        .consumers
        .consumer
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.check")
        .all(|(_, params)| params["agent_id"] == AGENT));
    let status = json!({"card_id":fresh["review_id"]});
    let approved = record(
        "card_status",
        crate::catalog_card_status::METHOD,
        &status,
        hire(&f, crate::catalog_card_status::METHOD, status.clone()).await,
        &mut records,
    );
    assert_eq!(approved["result"]["state"], "approved");
    assert_eq!(
        approved["result"]["selections"]["prefrontal"],
        input["install"]["selections"]
    );
    let taken = request(PERSONA, "hire-prepare-taken", Some(AGENT));
    assert_eq!(
        record(
            "agent_id_taken",
            METHOD,
            &taken,
            hire(&f, METHOD, taken.clone()).await,
            &mut records
        )["code"],
        "agent_id_taken"
    );

    let other = offered(&f, request(PERSONA, "hire-other", Some(OTHER))).await;
    let mut attempt = create(&other, "hire-other-create");
    attempt["name"] = json!("Another catalog hire");
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Updated persona section"});
    let changed = record(
        "review_changed",
        "agent.create",
        &attempt,
        hire(&f, "agent.create", attempt.clone()).await,
        &mut records,
    );
    assert_eq!(changed["code"], "review_changed");
    assert_eq!(changed["detail"]["agent_id"], OTHER);
    assert_ne!(changed["detail"]["review_digest"], other["review_digest"]);
    assert!(f.store().agent_row(OTHER).unwrap().is_none());
    let skill = request(NAME, "hire-skill", Some(OTHER));
    let wrong_kind = record(
        "kind_not_allowed",
        METHOD,
        &skill,
        hire(&f, METHOD, skill.clone()).await,
        &mut records,
    );
    assert_eq!(wrong_kind["code"], "kind_not_allowed");
    assert_eq!(
        wrong_kind["detail"],
        json!({"field":"spec.package","name":NAME,"kind":"skill"})
    );
    let outside = request(OUTSIDE, "hire-outside", Some(OTHER));
    assert_eq!(
        record(
            "publisher_not_trusted",
            METHOD,
            &outside,
            hire(&f, METHOD, outside.clone()).await,
            &mut records
        )["code"],
        "publisher_not_trusted"
    );
    f.tools.handler.clock = expired_clock;
    let mut expired = create(&changed["detail"], "hire-expired-create");
    expired["name"] = json!("Another catalog hire");
    assert_eq!(
        record(
            "review_expired",
            "agent.create",
            &expired,
            hire(&f, "agent.create", expired.clone()).await,
            &mut records
        )["code"],
        "review_expired"
    );
    assert!(f.store().agent_row(OTHER).unwrap().is_none());

    normalize_review_ids(
        &mut records,
        &[shown, fresh, other, changed["detail"].clone()],
    );
    published_file("catalog-hire-v1", "hire.json", records);
}

fn normalize_review_ids(records: &mut [String], reviews: &[Value]) {
    for (number, review) in reviews.iter().enumerate() {
        // Only review ids are random; the fixture fixes the drawn Alfonso id.
        let id = review["review_id"].as_str().unwrap();
        assert!(id.starts_with("review-") && id.len() == 39);
        for record in &mut *records {
            *record = record.replace(id, &format!("review-<generated-{}>", number + 1));
        }
    }
}
