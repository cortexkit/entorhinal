use super::*;
use crate::catalog_hire::METHOD;
use entorhinal_core::catalog_install_target::InstalledBy;

#[path = "pending_proof.rs"]
mod pending_proof;
#[path = "wire_refusals.rs"]
mod wire_refusals;

pub(super) const PERSONA: &str = "@cortexkit/hire-persona";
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
    serve_persona_version(f, name, "1.0.0", certified);
}

fn serve_persona_version(f: &Fixture, name: &str, version: &str, certified: bool) {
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
        "schema":"ck-package/v1", "name":name, "version":version, "kind":"persona",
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
    record["version"] = json!(version);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["version"] = json!(version);
    status["publisher_key"] = publisher["fingerprint"].clone();
    status["archive_sha256"] = record["archive_sha256"].clone();
    let signed_record = signed(record.clone(), publisher);
    let lookup = format!("/v1/packages/{}", &name[1..]);
    f.registry.serve(&lookup, Reply::bytes(json!({"name":name,"versions":[{
        "version":version,"record":record,"signature":signed_record["signature"],"status":signed(status,status_key)
    }]}).to_string()));
    f.registry.serve(
        &format!("{lookup}/{version}/ck.json"),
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

pub(super) async fn fixture() -> Fixture {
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
async fn catalog_hire_workspace_placement_binds_both_review_forms() {
    for v2 in [false, true] {
        let f = fixture().await;
        let requested_by = json!({"agent_id": f.tools.agents[1]});
        let mut prepare =
            json!({"package":PERSONA,"workspace_id":" W ","request_key":"prepare-workspace"});
        if v2 {
            prepare["review"] = json!("v2");
            prepare["requested_by"] = requested_by.clone();
        }
        let mut neither = prepare.clone();
        neither.as_object_mut().unwrap().remove("workspace_id");
        let mut both = prepare.clone();
        both["project_id"] = json!("P");
        let mut blank = prepare.clone();
        blank["workspace_id"] = json!("  ");
        let mut unknown = prepare.clone();
        unknown["workspace_id"] = json!("other-workspace");
        for (invalid, code) in [
            (neither, "invalid_request"),
            (both, "invalid_request"),
            (blank, "invalid_role_shape"),
            (unknown, "not_found"),
        ] {
            assert_eq!(error_code(hire(&f, METHOD, invalid).await), code, "v2={v2}");
        }
        let review = offered(&f, prepare.clone()).await;
        assert_eq!(review["agent_id"], AGENT);
        assert_eq!(offered(&f, prepare).await, review);

        let mut create = json!({"role":"workspace_head","name":"Catalog workspace head","tag":"test",
        "workspace_id":"W","request_key":"create-workspace","install":{
            "review_id":review["review_id"],"review_digest":review["review_digest"],
        }});
        if v2 {
            create["install"]["requested_by"] = requested_by;
        } else {
            create["install"]["ask_id"] = json!("hire-ask-workspace");
        }
        let before = f.store().generation().unwrap();
        for (field, wrong_value) in [
            ("workspace_id", "other-workspace"),
            ("role", "hiree"),
            ("project_id", "P"),
        ] {
            let mut wrong = create.clone();
            wrong[field] = json!(wrong_value);
            assert_eq!(
                error_code(hire(&f, "agent.create", wrong).await),
                "invalid_request",
                "v2={v2}, changed {field}"
            );
            assert_eq!(f.store().generation().unwrap(), before);
            assert!(f
                .store()
                .catalog_install_selection()
                .unwrap()
                .closure
                .is_empty());
        }
        if v2 {
            assert!(f
                .store()
                .catalog_hire_prepare_request("prepare-workspace")
                .unwrap()
                .is_none());
        }

        let result = result(hire(&f, "agent.create", create).await);
        assert_eq!(result["agent"]["agent_id"], AGENT);
        assert_eq!(result["agent"]["role"], "workspace_head");
        assert_eq!(result["agent"]["workspace_id"], "W");
        assert_eq!(result["install"]["state"], "installed");
    }
}

async fn hire_v2_for_person(f: &Fixture, package: &str, agent: &str, key: &str) -> Value {
    let mut prepare = request(package, &format!("{key}-prepare"), Some(agent));
    prepare["review"] = json!("v2");
    let review = result(hire(f, METHOD, prepare).await);
    assert_eq!(review["state"], "review", "{review}");
    let mut create = create(&review, &format!("{key}-create"));
    create["agent_id"] = json!(agent);
    create["install"].as_object_mut().unwrap().remove("ask_id");
    let created = result(hire(f, "agent.create", create).await);
    assert_eq!(created["install"]["state"], "installed", "{created}");
    review
}

async fn select_package_direct(f: &Fixture, package: &str, key: &str) {
    let target = crate::catalog_install_target::SET;
    let mut edit = json!({"request_key":key,"add":[{"name":package,"version":"1.0.0"}]});
    let reply = result(f.op(Principal::Direct, target, edit.clone()).await);
    if reply["state"] == "review" {
        edit["approve"] = json!({"review_digest": reply["review_digest"]});
        result(f.op(Principal::Direct, target, edit).await);
    }
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .iter()
        .any(|pin| pin.name == package));
}

fn hire_consumer_check_calls(f: &Fixture) -> usize {
    f.consumers
        .consumer
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.check")
        .count()
}

#[tokio::test]
async fn catalog_hire_review_v2_already_skips_consumer_checks_and_new_generation() {
    let mut f = fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    hire_v2_for_person(&f, PERSONA, AGENT, "v2-already-first").await;

    // Build Fonso 1's install generation without acknowledging it on consumers'
    // behalf: it is `ready` while consumers are still switching over.
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("fonso-1-ready".into()), clock())
        .await
        .unwrap());
    let generations = f.store().catalog_install_generations().unwrap();
    assert_eq!(generations.len(), 1);
    assert_eq!(generations[0].0.state, "ready");

    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":false,"refusals":[{"reason":"still activating"}]});
    f.consumers.consumer.calls.lock().unwrap().clear();

    let mut prepare = request(PERSONA, "v2-already-second-prepare", Some(OTHER));
    prepare["review"] = json!("v2");
    let already = result(hire(&f, METHOD, prepare).await);
    assert_eq!(
        already,
        json!({
            "agent_id": OTHER,
            "already": true,
            "persona": {"name": PERSONA, "version": "1.0.0"},
        })
    );
    assert_eq!(hire_consumer_check_calls(&f), 0);

    let selection_before = f.store().catalog_install_selection().unwrap();
    let generations_before = serde_json::to_value(&generations).unwrap();
    let create = json!({
        "role":"hiree", "name":"Second catalog hire", "tag":"test", "project_id":"P",
        "agent_id": already["agent_id"], "request_key":"v2-already-second-create",
        "install":{"persona":already["persona"]},
    });
    let created = result(hire(&f, "agent.create", create).await);
    assert_eq!(created["agent"]["agent_id"], OTHER);
    assert_eq!(created["install"]["state"], "installed");
    assert_eq!(created["install"]["package"], PERSONA);
    assert_eq!(created["install"]["version"], "1.0.0");
    assert!(created["install"].get("generation").is_none(), "{created}");
    assert_eq!(
        f.store().catalog_install_selection().unwrap(),
        selection_before
    );
    assert_eq!(
        serde_json::to_value(f.store().catalog_install_generations().unwrap()).unwrap(),
        generations_before
    );
    assert_eq!(hire_consumer_check_calls(&f), 0);
    assert!(f.store().agent_row(AGENT).unwrap().is_some());
    assert!(f.store().agent_row(OTHER).unwrap().is_some());
}

#[tokio::test]
async fn catalog_hire_review_v2_already_request_key_replay_and_conflict() {
    let mut f = fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    select_package_direct(&f, PERSONA, "select-for-replay").await;
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("replay-ready".into()), clock())
        .await
        .unwrap());

    f.consumers.consumer.calls.lock().unwrap().clear();
    let mut prepare = request(PERSONA, "v2-already-replay", Some(OTHER));
    prepare["review"] = json!("v2");
    let first = result(hire(&f, METHOD, prepare.clone()).await);
    assert_eq!(
        first,
        json!({
            "agent_id": OTHER,
            "already": true,
            "persona": {"name": PERSONA, "version": "1.0.0"},
        })
    );
    assert_eq!(result(hire(&f, METHOD, prepare.clone()).await), first);

    // Replaying after `agent.create` has used the id returns the saved offer too.
    let create = json!({
        "role":"hiree", "name":"Replay hire", "tag":"test", "project_id":"P",
        "agent_id": first["agent_id"], "request_key":"v2-already-replay-create",
        "install":{"persona":first["persona"]},
    });
    assert_eq!(
        result(hire(&f, "agent.create", create).await)["install"]["state"],
        "installed"
    );
    assert_eq!(result(hire(&f, METHOD, prepare.clone()).await), first);
    assert_eq!(hire_consumer_check_calls(&f), 0);

    let mut wrong_version = prepare.clone();
    wrong_version["version"] = json!("1.0.0");
    assert_eq!(
        error_code(hire(&f, METHOD, wrong_version).await),
        "request_key_conflict"
    );
    let mut wrong_package = prepare.clone();
    wrong_package["package"] = json!(OUTSIDE);
    assert_eq!(
        error_code(hire(&f, METHOD, wrong_package).await),
        "request_key_conflict"
    );
    let mut wrong_agent = prepare.clone();
    wrong_agent["agent_id"] = json!(AGENT);
    assert_eq!(
        error_code(hire(&f, METHOD, wrong_agent).await),
        "request_key_conflict"
    );
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
    assert_eq!(hire_consumer_check_calls(&f), 0);
}

#[tokio::test]
async fn catalog_hire_review_v2_already_version_mismatch_refuses_pin_conflict() {
    let mut f = fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    select_package_direct(&f, PERSONA, "select-for-version").await;
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("version-ready".into()), clock())
        .await
        .unwrap());
    f.consumers.consumer.calls.lock().unwrap().clear();

    let mut prepare = request(PERSONA, "v2-already-wrong-version", Some(OTHER));
    prepare["review"] = json!("v2");
    prepare["version"] = json!("2.0.0");
    let outcome = hire(&f, METHOD, prepare).await;
    assert_eq!(error_code(outcome), "pin_conflict");
    assert!(f
        .store()
        .catalog_hire_prepare_request("v2-already-wrong-version")
        .unwrap()
        .is_none());
    assert!(f
        .store()
        .catalog_review_v2_for_hire("v2-already-wrong-version")
        .unwrap()
        .is_none());
    assert_eq!(hire_consumer_check_calls(&f), 0);
}

#[tokio::test]
async fn catalog_hire_review_v2_already_requires_local_generation() {
    let mut f = fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    select_package_direct(&f, PERSONA, "select-not-local").await;
    assert!(f.store().catalog_install_generations().unwrap().is_empty());

    // A selection pin with no local generation covering it still gets a review.
    let mut prepare = request(PERSONA, "v2-not-local-review", Some(AGENT));
    prepare["review"] = json!("v2");
    let review = result(hire(&f, METHOD, prepare).await);
    assert_eq!(review["state"], "review", "{review}");
    assert!(review.get("already").is_none());
    assert!(review["review_id"].is_string());
    assert!(f
        .store()
        .catalog_hire_prepare_request("v2-not-local-review")
        .unwrap()
        .is_none());

    // Once a local generation carries the persona, the next hire is `already`.
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("now-local".into()), clock())
        .await
        .unwrap());
    assert_eq!(
        f.store().catalog_install_generations().unwrap()[0].0.state,
        "ready"
    );
    let mut next = request(PERSONA, "v2-now-local-already", Some(OTHER));
    next["review"] = json!("v2");
    let already = result(hire(&f, METHOD, next).await);
    assert_eq!(already["already"], json!(true), "{already}");
    assert_eq!(
        already["persona"],
        json!({"name": PERSONA, "version": "1.0.0"})
    );
}

#[tokio::test]
async fn catalog_hire_review_publisher_marks_only_root_certified_signers() {
    let f = fixture().await;
    let input = request(PERSONA, "certified-review", None);
    let certified = offered(&f, input.clone()).await;
    assert_eq!(certified["publisher"]["first_party"], true);
    assert_eq!(offered(&f, input).await, certified);
    let outside = offered(&f, request(OUTSIDE, "outside-review", None)).await;
    assert!(outside["publisher"].get("first_party").is_none());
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
    assert_agent_pin_tables_dropped(&f.store());
}

#[tokio::test]
async fn catalog_hire_resumes_after_agent_write_failure() {
    let mut f = fixture().await;
    let review = offered(&f, request(PERSONA, "prepare-retry", None)).await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_hire_create BEFORE INSERT ON agent BEGIN SELECT RAISE(ABORT,'test agent write failure'); END").unwrap();
    let input = create(&review, "create-retry");
    assert_eq!(
        error_code(hire(&f, "agent.create", input.clone()).await),
        "storage_error"
    );
    let store = f.store();
    assert!(store.agent_row(AGENT).unwrap().is_none());
    assert_agent_pin_tables_dropped(&store);
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins[0].name, PERSONA);
    assert_eq!(selection.pins[0].installed_by, InstalledBy::AgentRequest);
    assert_eq!(selection.pins[0].card_id.as_deref(), Some("hire-ask-123"));
    let generation = store.generation().unwrap();
    assert_eq!(
        review_status(&f, "prefrontal", &review["review_id"]).await["state"],
        "approved"
    );
    db.execute_batch("DROP TRIGGER fail_hire_create").unwrap();
    f.tools.handler.clock = expired_clock;
    let mut changed_request = input.clone();
    changed_request["install"]["ask_id"] = json!("other-ask");
    assert_eq!(
        error_code(hire(&f, "agent.create", changed_request).await),
        "request_key_conflict"
    );
    let installed = result(hire(&f, "agent.create", input.clone()).await);
    assert_eq!(installed["install"]["state"], "installed");
    assert_eq!(installed["install"]["generation"], generation);
    assert_eq!(
        store
            .agent_row(AGENT)
            .unwrap()
            .unwrap()
            .request_key
            .as_deref(),
        Some("create-retry")
    );
    assert_eq!(store.catalog_install_selection().unwrap(), selection);
    assert_eq!(store.generation().unwrap(), generation + 1);
    assert_eq!(result(hire(&f, "agent.create", input).await), installed);
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.check")
            .count(),
        2
    );
}

#[tokio::test]
async fn catalog_review_v2_cutover_refuses_old_hire_offer_and_staged_create() {
    let mut f = fixture().await;
    let input = request(PERSONA, "prepare-before-cutover", None);
    let review = offered(&f, input.clone()).await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_install BEFORE INSERT ON catalog_install_pin BEGIN SELECT RAISE(ABORT,'test install write failure'); END").unwrap();
    let create = create(&review, "staged-before-cutover");
    assert_eq!(
        error_code(hire(&f, "agent.create", create.clone()).await),
        "storage_error"
    );
    assert_eq!(
        error_code(hire(&f, "agent.create", create.clone()).await),
        "storage_error"
    );
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    db.execute_batch("DROP TRIGGER fail_install").unwrap();
    f.tools.handler.legacy_review_retired = true;
    assert_eq!(error_code(hire(&f, METHOD, input).await), "review_required");
    assert_eq!(
        error_code(hire(&f, "agent.create", create).await),
        "review_required"
    );
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
}

#[tokio::test]
async fn catalog_hire_retry_refuses_if_the_committed_persona_was_removed_or_updated() {
    let mut records = Vec::new();
    let mut reviews = Vec::new();
    for (update, expected) in [(false, "package_not_installed"), (true, "pin_conflict")] {
        let mut f = fixture().await;
        f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
        let review = offered(&f, request(PERSONA, "prepare-resume-refusal", None)).await;
        let input = create(&review, "create-resume-refusal");
        let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
        db.execute_batch("CREATE TRIGGER fail_agent BEFORE INSERT ON agent BEGIN SELECT RAISE(ABORT,'test agent write failure'); END").unwrap();
        assert_eq!(
            error_code(hire(&f, "agent.create", input.clone()).await),
            "storage_error"
        );
        assert_eq!(
            f.store().catalog_install_selection().unwrap().pins[0].name,
            PERSONA
        );
        db.execute_batch("DROP TRIGGER fail_agent").unwrap();
        let mut edit = if update {
            serve_persona_version(&f, PERSONA, "2.0.0", true);
            json!({"request_key":"change-persona","update":{"name":PERSONA,"version":"2.0.0"}})
        } else {
            json!({"request_key":"remove-persona","remove":[PERSONA]})
        };
        let target = crate::catalog_install_target::SET;
        let reply = result(f.op(Principal::Direct, target, edit.clone()).await);
        if update {
            edit["approve"] = json!({"review_digest":reply["review_digest"]});
            result(f.op(Principal::Direct, target, edit).await);
        }
        let before = f.store().generation().unwrap();
        let refusal = record(
            expected,
            "agent.create",
            &input,
            hire(&f, "agent.create", input.clone()).await,
            &mut records,
        );
        assert_eq!(refusal["code"], expected, "{refusal}");
        assert_eq!(f.store().generation().unwrap(), before);
        assert!(f.store().agent_row(AGENT).unwrap().is_none());
        reviews.push(review);
    }
    normalize_review_ids(&mut records, &reviews);
    published_file("catalog-hire-v1", "retry-refusals.json", records);
}

#[tokio::test]
async fn catalog_install_tool_no_question_places_certified_persona_without_card() {
    let f = fixture().await;
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    let args = json!({"package":PERSONA});
    let reply = crate::tool_provider::tests::response_body(
        f.tools.call("catalog_install", args.clone()).await,
    );
    assert_eq!(
        tool_result(HandlerOutcome::Response(reply.clone()))["state"],
        "installed"
    );
    assert_eq!(f.cingulate.card_count(), 0);
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(selection.pins[0].installed_by, InstalledBy::AgentRequest);
    assert!(selection.pins[0].card_id.is_none());
    assert_agent_pin_tables_dropped(&f.store());
    published_file(
        "catalog-hire-v1",
        "catalog-install-no-question.json",
        vec![format!(
            "  {}",
            json!({
                "case":"no_question","request_bytes":json!({"name":"catalog_install","arguments":args}).to_string(),
                "outcome":"response","reply_bytes":String::from_utf8(reply).unwrap(),
            })
        )],
    );
}

/// An install planned while the setting needed no question, but not yet
/// written, asks once the person has changed the setting.
#[tokio::test]
async fn catalog_install_tool_unfinished_no_question_install_asks_after_the_setting_tightens() {
    use entorhinal_core::agent::consent::Authorization;
    let f = fixture().await;
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_install BEFORE INSERT ON catalog_install_pin BEGIN SELECT RAISE(ABORT,'test install write failure'); END").unwrap();
    assert_eq!(
        error_code(f.install_package(PERSONA).await),
        "storage_error"
    );
    assert_eq!(f.cingulate.card_count(), 0);
    db.execute_batch("DROP TRIGGER fail_install").unwrap();

    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"ask_with_check"}),
    )
    .await;
    assert_eq!(
        tool_result(f.install_package(PERSONA).await),
        json!({"state":"waiting_for_approval","card_id":"el_1"})
    );
    assert_eq!(agent_requests_install_card(&f)["require_presence"], true);
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());

    f.cingulate.script(
        "consent.await",
        crate::fake_cingulate::Effect::AnswerWithPresence,
    );
    assert_eq!(
        tool_result(f.install_package(PERSONA).await)["state"],
        "installed"
    );
    assert_eq!(f.cingulate.card_count(), 1);
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(selection.pins[0].card_id.as_deref(), Some("el_1"));
    let audit = install_audit(&f);
    assert_eq!(audit.len(), 1);
    assert_eq!(
        audit[0].authorization,
        Authorization::Card {
            id: "el_1".into(),
            answer: "approve_once".into(),
        }
    );
}

#[tokio::test]
async fn catalog_install_target_reviews_admit_skill_flow_and_persona_roots() {
    let skill = Fixture::new().await;
    let flow = Fixture::flow().await;
    let persona = fixture().await;
    let mut records = Vec::new();
    let mut ids = Vec::new();
    for (f, name, kind) in [
        (&skill, NAME, "skill"),
        (&flow, FLOW_NAME, "flow"),
        (&persona, PERSONA, "persona"),
    ] {
        *f.consumers.consumer.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Computer install review","card_facts":{"computer_install":true}});
        let op = crate::catalog_install_target::SET;
        let input =
            json!({"request_key":format!("review-{kind}"),"add":[{"name":name,"version":"1.0.0"}]});
        let body = record(
            kind,
            op,
            &input,
            f.op(Principal::Direct, op, input.clone()).await,
            &mut records,
        );
        let reply = body["result"].clone();
        assert_eq!(reply["state"], "review", "{kind}: {body}");
        assert_eq!(reply["subject"]["kind"], kind);
        if kind == "persona" {
            assert_eq!(reply["publisher"]["first_party"], true);
        } else {
            assert!(reply["publisher"].get("first_party").is_none());
        }
        assert!(f
            .store()
            .catalog_install_selection()
            .unwrap()
            .closure
            .is_empty());
        ids.push(reply);
    }
    normalize_review_ids(&mut records, &ids);
    published_file("catalog-hire-v1", "new-root-reviews.json", records);
}

fn app_create(review: &Value, key: &str) -> Value {
    let mut input = create(review, key);
    let install = input["install"].as_object_mut().unwrap();
    install.remove("ask_id");
    install.insert("approval".into(), json!({"app":true}));
    input
}

fn assert_app_provenance(f: &Fixture, install: &Value) {
    let selection = f.store().catalog_install_selection().unwrap();
    let saved = selection
        .pins
        .iter()
        .find(|pin| pin.name == install["package"])
        .unwrap();
    assert_eq!(saved.installed_by, InstalledBy::Person);
    assert!(saved.card_id.is_none());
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
    assert_agent_pin_tables_dropped(&f.store());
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
    assert_app_provenance(&f, &installed["install"]);
    assert_eq!(result(hire(&f, "agent.create", input).await), installed);
    assert_eq!(confirm.calls.lock().unwrap().len(), 2);
    assert!(confirm
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(op, summary, _)| {
            op.as_deref() == Some(APPROVE_REVIEW_WITH_PICKS) && summary.contains(PERSONA)
        }));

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
    assert_app_provenance(&f, &installed["result"]["install"]);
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
        .all(|(_, params)| params.get("agent_id").is_none()));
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

    let already_request = request(PERSONA, "hire-already", Some(OTHER));
    let already = record(
        "already",
        METHOD,
        &already_request,
        hire(&f, METHOD, already_request.clone()).await,
        &mut records,
    )["result"]
        .clone();
    assert_eq!(
        already,
        json!({"already":true,"agent_id":OTHER,"persona":{"name":PERSONA,"version":"1.0.0"}})
    );
    let mut already_create = create(&fresh, "hire-already-create");
    already_create["name"] = json!("Second hire");
    already_create["agent_id"] = already["agent_id"].clone();
    already_create["install"] = json!({"persona":already["persona"]});
    let result = record(
        "create_already",
        "agent.create",
        &already_create,
        hire(&f, "agent.create", already_create.clone()).await,
        &mut records,
    );
    assert_eq!(result["result"]["agent"]["agent_id"], OTHER);

    let mut f = fixture().await;
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let other = offered(&f, request(OUTSIDE, "hire-other", Some(OTHER))).await;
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
        json!({"name":NAME,"expected_kind":"persona"})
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

    let f = fixture().await;
    let params =
        json!({"package":PERSONA,"workspace_id":"W","request_key":"hire-prepare-workspace"});
    let workspace_review = record(
        "prepare_workspace",
        METHOD,
        &params,
        hire(&f, METHOD, params.clone()).await,
        &mut records,
    )["result"]
        .clone();
    let mut params = create(&workspace_review, "hire-create-workspace");
    params.as_object_mut().unwrap().remove("project_id");
    params["role"] = json!("workspace_head");
    params["workspace_id"] = json!("W");
    let workspace_head = record(
        "create_workspace_head",
        "agent.create",
        &params,
        hire(&f, "agent.create", params.clone()).await,
        &mut records,
    );
    assert_eq!(workspace_head["result"]["agent"]["workspace_id"], "W");
    assert_eq!(workspace_head["result"]["install"]["state"], "installed");

    normalize_review_ids(
        &mut records,
        &[
            shown,
            fresh,
            other,
            changed["detail"].clone(),
            workspace_review,
        ],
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
