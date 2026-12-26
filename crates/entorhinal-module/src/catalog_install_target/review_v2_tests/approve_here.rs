use super::*;
use crate::catalog_agent::tests::install_target::replace;
use crate::served_vectors::published_file;
use crate::tool_provider::tests::response_body;
use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};

const INSTALLED: &str = "catalog.installed";
const SECOND_ROOT: &str = "@example/persona-second-root";

async fn approval_fixture() -> V2 {
    let v2 = v2_fixture().await;
    v2.f.tools
        .handler
        .health
        .origin
        .set_daemon(Some("a1b2c3d4e5f60718293a4b5c6d7e8f90".into()));
    v2
}

fn approve_here(name: &str, version: &str) -> Value {
    json!({"change":{"approve_here":{"name":name,"version":version}},"review":"v2"})
}

fn serve_hello_skill_version(registry: &FakeRegistry, version: &str) {
    use base64::Engine as _;

    let records = vectors("record");
    let skill = &records["packages"]["skill"];
    let template = base64::engine::general_purpose::STANDARD
        .decode(skill["archive_base64"].as_str().unwrap())
        .unwrap();
    let parsed = archive::read(&template).unwrap();
    let mut manifest: Value =
        serde_json::from_str(skill["manifest_text"].as_str().unwrap()).unwrap();
    manifest["version"] = json!(version);
    let manifest = manifest.to_string();
    let mut members = vec![archive::Member::regular("ck.json", manifest.as_bytes())];
    members.extend(
        parsed
            .iter()
            .filter(|(path, _)| path.as_str() != "ck.json")
            .map(|(path, bytes)| archive::Member::regular(path, bytes)),
    );
    let bytes = archive::write(&members).unwrap();
    let release = serve_signed_archive(
        registry,
        NAME,
        version,
        manifest,
        bytes,
        Value::Null,
        &records["keys"]["trusted"],
    );
    list_section_versions(registry, NAME, &[release]);
}

async fn select_on_phone(f: &Fixture, name: &str) -> RouteKey {
    let phone = bind(f, 80, crate::tests::phone_stamp(None)).await;
    change_on_phone(f, phone, add(name), name).await;
    phone
}

async fn change_on_phone(f: &Fixture, phone: RouteKey, change: Value, key: &str) {
    let mut records = Vec::new();
    let review = routed(f, phone, &mut records, "select", PREPARE, change).await;
    assert!(review.get("result").is_some(), "{review}");
    let applied = routed(
        f,
        phone,
        &mut records,
        "select-apply",
        APPLY_CHECKED,
        apply(&review["result"], key),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
}

fn seed_approved(f: &Fixture, names: &[&str]) {
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    store
        .catalog_record_local_install_approval(
            &InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages: selection
                    .closure
                    .iter()
                    .filter(|pin| names.contains(&pin.name.as_str()))
                    .cloned()
                    .collect(),
                review: None,
                tool_request: None,
            },
            &selection.digest().unwrap(),
            &Value::Null,
            clock(),
        )
        .unwrap();
}

fn row<'a>(rows: &'a Value, name: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap()
}

async fn inventory(f: &Fixture, records: &mut Vec<String>, case: &str) -> Value {
    let reply = response_body(app(f, INSTALLED, json!({})).await);
    let reply = std::str::from_utf8(&reply).unwrap();
    // The catalog-installed-v1 samples use structured rows rather than bytes.
    records.push(format!(
        "  {{\"case\":{case:?},\"op\":{INSTALLED:?},\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}"
    ));
    serde_json::from_str::<Value>(reply).unwrap()["result"]["packages"].clone()
}

async fn review_inventory(f: &Fixture, records: &mut Vec<String>, case: &str) -> Value {
    local(f, records, case, INSTALLED, json!({})).await["result"]["packages"].clone()
}

#[tokio::test]
async fn catalog_review_v2_phone_checked_apply_vectors() {
    let V2 { f, confirm, .. } = approval_fixture().await;
    let phone = bind(&f, 80, crate::tests::phone_stamp(None)).await;
    let mut records = Vec::new();
    checked_phone_change(
        &f,
        phone,
        &mut records,
        "phone-install",
        add(NAME),
        "phone-install",
    )
    .await;
    assert_phone_prompts(&confirm, phone, 1);

    let request_key = "phone-update";
    let selection_review = routed(
        &f,
        phone,
        &mut records,
        "phone-prepare-remove",
        PREPARE,
        json!({"change":{"remove":{"name":NAME}},"review":"v2"}),
    )
    .await;
    assert_eq!(selection_review["result"]["complete"], true);
    for (case, method, code) in [
        (
            "phone-apply-remove-refused",
            APPLY,
            "use_review_apply_checked",
        ),
        (
            "phone-checked-refuses-remove",
            APPLY_CHECKED,
            "invalid_params",
        ),
    ] {
        let refused = routed(
            &f,
            phone,
            &mut records,
            case,
            method,
            apply(&selection_review["result"], request_key),
        )
        .await;
        assert_eq!(refused["code"], code, "{refused}");
        if method == APPLY_CHECKED {
            assert_eq!(refused["detail"]["field"], "review_id");
        }
    }
    assert_phone_prompts(&confirm, phone, 1);

    // Both removal refusals leave this key available for a different review.
    serve_hello_skill_version(&f.registry, "2.0.0");
    checked_phone_change(
        &f,
        phone,
        &mut records,
        "phone-update",
        json!({"change":{"update":{"name":NAME,"version":"2.0.0"}},"review":"v2"}),
        request_key,
    )
    .await;
    assert_phone_prompts(&confirm, phone, 2);

    let request_key = "phone-approve-here";
    let (args, applied) = checked_phone_change(
        &f,
        phone,
        &mut records,
        "phone-approve-here",
        approve_here(NAME, "2.0.0"),
        request_key,
    )
    .await;
    assert_phone_prompts(&confirm, phone, 3);

    let status = routed(
        &f,
        phone,
        &mut records,
        "phone-approve-here-status",
        STATUS,
        json!({"request_key":request_key}),
    )
    .await;
    assert_eq!(
        status["result"],
        json!({"state":"applied","generation":applied["result"]["generation"]}),
    );
    assert_eq!(
        routed(
            &f,
            phone,
            &mut records,
            "phone-approve-here-replay",
            APPLY_CHECKED,
            args.clone(),
        )
        .await,
        applied,
    );
    let refused = routed(
        &f,
        phone,
        &mut records,
        "phone-legacy-replay-refused",
        APPLY,
        args.clone(),
    )
    .await;
    assert_eq!(refused["code"], "use_review_apply_checked", "{refused}");

    // Review retention and attempt retention are independent.
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    let purged = db
        .execute(
            "DELETE FROM catalog_review_v2 WHERE review_id = ?1",
            [args["review_id"].as_str().unwrap()],
        )
        .unwrap();
    assert_eq!(purged, 1);
    for (case, method) in [
        ("phone-legacy-purged-review", APPLY),
        ("phone-checked-purged-review", APPLY_CHECKED),
    ] {
        let refused = routed(&f, phone, &mut records, case, method, args.clone()).await;
        assert_eq!(refused["code"], "review_unknown", "{refused}");
    }
    assert_eq!(
        routed(
            &f,
            phone,
            &mut records,
            "phone-purged-review-status",
            STATUS,
            json!({"request_key":request_key}),
        )
        .await,
        status,
    );
    assert_phone_prompts(&confirm, phone, 3);
    publish("phone-checked.json", records);
}

async fn checked_phone_change(
    f: &Fixture,
    phone: RouteKey,
    records: &mut Vec<String>,
    case: &str,
    change: Value,
    key: &str,
) -> (Value, Value) {
    let review = routed(f, phone, records, case, PREPARE, change).await;
    assert_eq!(review["result"]["complete"], true, "{review}");
    assert_eq!(review["result"]["subject"]["kind"], "skill", "{review}");
    assert_eq!(row(&review["result"]["packages"], NAME)["kind"], "skill");
    let args = apply(&review["result"], key);
    let refused = routed(
        f,
        phone,
        records,
        &format!("{case}-legacy-apply-refused"),
        APPLY,
        args.clone(),
    )
    .await;
    assert_eq!(refused["code"], "use_review_apply_checked", "{refused}");
    let applied = routed(
        f,
        phone,
        records,
        &format!("{case}-apply"),
        APPLY_CHECKED,
        args.clone(),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    (args, applied)
}

fn assert_phone_prompts(confirm: &AppConfirmation, phone: RouteKey, count: usize) {
    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), count);
    assert!(
        calls
            .iter()
            .all(|(op, _, route)| op.is_none() && *route == phone),
        "{calls:?}"
    );
}

#[tokio::test]
async fn catalog_installed_approval_here_marks_unapproved_selection() {
    let V2 { f, .. } = approval_fixture().await;
    select_on_phone(&f, NAME).await;
    let read = local(&f, &mut vec![], "waiting", INSTALLED, json!({})).await;
    assert_eq!(read["result"]["packages"][0]["approval_here"], "needed");
}

#[tokio::test]
async fn catalog_review_v2_approval_here_prepares_selected_release() {
    let V2 { f, .. } = approval_fixture().await;
    select_on_phone(&f, NAME).await;
    let prepared = local(
        &f,
        &mut vec![],
        "prepare",
        PREPARE,
        approve_here(NAME, "1.0.0"),
    )
    .await;
    assert_eq!(prepared["result"]["subject"]["name"], NAME, "{prepared}");
}

#[tokio::test]
async fn catalog_review_v2_approval_here_refuses_a_moved_dependency_before_fetching_it() {
    let V2 {
        f,
        confirm,
        modules,
    } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    select_on_phone(&f, CTO).await;
    modules.calls.lock().unwrap().clear();
    let offered = result(app(&f, PREPARE, approve_here(CTO, "1.0.0")).await);
    let checks = modules.checks("basal");
    assert_eq!(checks.len(), 1);
    let packages = checks[0]["packages"].as_array().unwrap();
    assert_eq!(packages.len(), 1);
    assert_eq!(packages[0]["name"], BOARD_TIDY);
    assert_eq!(packages[0]["status"], "present");
    assert!(modules.checks("prefrontal").is_empty());
    let store = f.store();
    let mut selection = store.catalog_install_selection().unwrap();
    let dependency = selection
        .closure
        .iter_mut()
        .find(|pin| pin.name == BOARD_TIDY)
        .unwrap();
    // The local registry fixture does not yet serve version 2.0.0 of this dependency.
    dependency.version = "2.0.0".into();
    replace(&store, selection, "peer-moved-dependency");
    let prompt_count = confirm.calls.lock().unwrap().len();
    let refused = local(
        &f,
        &mut vec![],
        "stale-dependency",
        APPLY,
        apply(&offered, "stale-dependency"),
    )
    .await;
    assert_eq!(refused["code"], "review_changed");
    assert_eq!(confirm.calls.lock().unwrap().len(), prompt_count);
}

/// This computer can use the persona but has no module for the flow it needs.
/// The generation leaves the flow out, so approving the persona is enough.
#[tokio::test]
async fn catalog_review_v2_approval_here_leaves_out_a_dependency_without_a_consumer() {
    let V2 { f, modules, .. } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    select_on_phone(&f, CTO).await;
    modules
        .no_automations
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    let approved = |name: &str| {
        let pin = selection
            .closure
            .iter()
            .find(|pin| pin.name == name)
            .unwrap();
        store.catalog_install_has_local_approval(pin).unwrap()
    };
    let refused = f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("unapproved".into()), clock())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "publisher_trust_required");

    let review = result(app(&f, PREPARE, approve_here(CTO, "1.0.0")).await);
    assert_eq!(review["complete"], true, "{review}");
    assert!(review.get("incomplete").is_none(), "{review}");
    let persona = row(&review["packages"], CTO);
    assert_eq!(persona["approval_here"], "needed");
    assert!(persona.get("here").is_none(), "{review}");
    let flow = row(&review["packages"], BOARD_TIDY);
    assert_eq!(flow["here"], "skipped");
    assert!(flow.get("approval_here").is_none(), "{review}");

    let applied = result(app(&f, APPLY, apply(&review, "no-flow-consumer")).await);
    assert_eq!(applied["state"], "applied");
    assert!(approved(CTO));
    // Nobody checked the flow here, so it still needs an approval of its own.
    assert!(!approved(BOARD_TIDY));
    prepare_generation(&f, "approved-persona").await;
    let (generation, facts) = store.catalog_install_generations().unwrap().remove(0);
    let closure: Vec<_> = generation.closure.iter().map(|pin| &pin.name).collect();
    assert_eq!(closure, [CTO]);
    assert_eq!(facts.skipped[BOARD_TIDY].reason.code(), "no_consumer");
}

/// The flow is the only package left to approve, and no module here can check
/// it, so the review stays incomplete.
#[tokio::test]
async fn catalog_review_v2_approval_here_refuses_an_unchecked_unapproved_package() {
    let V2 { f, modules, .. } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    select_on_phone(&f, CTO).await;
    seed_approved(&f, &[CTO]);
    modules
        .no_automations
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let review = result(app(&f, PREPARE, approve_here(CTO, "1.0.0")).await);
    assert_eq!(review["complete"], false, "{review}");
    assert_eq!(
        review["incomplete"],
        json!([{"package":BOARD_TIDY,"version":"1.0.0","code":"no_consumer"}])
    );
    let refused = refusal(app(&f, APPLY, apply(&review, "unchecked-flow")).await);
    assert_eq!(refused["code"], "review_incomplete", "{refused}");
}

struct InventoryWatch {
    notices: tokio::sync::mpsc::UnboundedSender<Value>,
    stop: tokio::sync::Notify,
}

#[async_trait]
impl crate::watches::WatchTransport for InventoryWatch {
    async fn emit(&self, body: Vec<u8>) -> Result<(), crate::HandlerError> {
        self.notices
            .send(serde_json::from_slice(&body).unwrap())
            .unwrap();
        Ok(())
    }

    async fn ended(&self) {
        self.stop.notified().await;
    }
}

#[tokio::test]
async fn catalog_installed_approval_here_watch_notices_marker_change() {
    let V2 { f, .. } = approval_fixture().await;
    let phone = select_on_phone(&f, NAME).await;
    let review = result(app(&f, PREPARE, approve_here(NAME, "1.0.0")).await);
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = InventoryWatch {
        notices,
        stop: Default::default(),
    };
    let request = json!({"method":crate::watches::CATALOG_INSTALLED,"params":{}}).to_string();
    let stream = f
        .tools
        .handler
        .serve_watch(&sink, request.as_bytes(), phone);
    let client = async {
        assert_eq!(received.recv().await.unwrap()["cursor"]["seq"], 0);
        let applied = result(app(&f, APPLY, apply(&review, "watch-approval")).await);
        assert_eq!(applied["state"], "applied");
        // No generation task is running: only the local approval marker changed.
        assert_eq!(received.recv().await.unwrap()["cursor"]["seq"], 1);
        sink.stop.notify_one();
    };
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(stream, client)
    })
    .await
    .expect("the inventory watch must notice local approval");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
}

#[tokio::test]
async fn catalog_review_v2_approval_here_wakes_install_generation() {
    use std::time::Duration;
    let V2 { f, .. } = approval_fixture().await;
    select_on_phone(&f, NAME).await;
    let store = f.store();
    f.tools.handler.start_catalog_install_target();
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.catalog_install_error().unwrap().as_deref() != Some("publisher_trust_required")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("generation should wait for publisher trust");
    let review = result(app(&f, PREPARE, approve_here(NAME, "1.0.0")).await);
    let applied = result(app(&f, APPLY, apply(&review, "activate-after-approval")).await);
    assert_eq!(applied["state"], "applied");
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some((generation, _)) = store
                .catalog_install_generations()
                .unwrap()
                .into_iter()
                .next()
            {
                break generation;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    f.tools.handler.stop_catalog_install_target().await;
    let generation = status.expect("approval should wake reconciliation before its periodic retry");
    if generation.state == "ready" {
        store
            .catalog_ack_install_generation(&generation.generation_id, "prefrontal", clock())
            .unwrap();
    }
    let rows = inventory(&f, &mut vec![], "active-after-approval").await;
    assert_eq!(row(&rows, NAME)["here"], "active");
}

#[tokio::test]
async fn catalog_installed_approval_here_vectors() {
    let V2 { f, .. } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    let phone = select_on_phone(&f, CTO).await;
    let mut records = Vec::new();
    let both_needed = inventory(&f, &mut records, "release-and-dependency-need-approval").await;
    for package in [CTO, BOARD_TIDY] {
        assert_eq!(row(&both_needed, package)["approval_here"], "needed");
    }
    seed_approved(&f, &[CTO]);
    let only_dependency = inventory(
        &f,
        &mut records,
        "parent-approved-but-dependency-needs-approval",
    )
    .await;
    assert!(row(&only_dependency, CTO).get("approval_here").is_none());
    assert_eq!(row(&only_dependency, BOARD_TIDY)["approval_here"], "needed");

    let review = result(app(&f, PREPARE, approve_here(CTO, "1.0.0")).await);
    let applied = result(app(&f, APPLY, apply(&review, "approve-dependency")).await);
    assert_eq!(applied["state"], "applied");
    let approved = inventory(&f, &mut records, "release-and-dependency-approved").await;
    for package in [CTO, BOARD_TIDY] {
        assert!(row(&approved, package).get("approval_here").is_none());
        assert_eq!(
            row(&approved, package)["here"],
            row(&both_needed, package)["here"]
        );
    }

    serve_persona_version(&f.registry, CTO, "2.0.0", &[BOARD_TIDY], None);
    let update = json!({"change":{"update":{"name":CTO,"version":"2.0.0"}},"review":"v2"});
    change_on_phone(&f, phone, update, "select-later-release").await;
    let newer = inventory(&f, &mut records, "later-version-needs-approval-again").await;
    assert_eq!(row(&newer, CTO)["version"], "2.0.0");
    assert_eq!(row(&newer, CTO)["approval_here"], "needed");
    assert!(row(&newer, BOARD_TIDY).get("approval_here").is_none());
    published_file("catalog-installed-v1", "approval-here.json", records);
}

#[tokio::test]
async fn catalog_review_v2_approval_here_vectors() {
    let V2 { mut f, confirm, .. } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    serve_persona_with_flows(&f.registry, SECOND_ROOT, &[BOARD_TIDY]);
    serve_first_party(&mut f, false);
    let phone = select_on_phone(&f, CTO).await;
    change_on_phone(&f, phone, add(SECOND_ROOT), SECOND_ROOT).await;
    change_on_phone(&f, phone, add(FIRST_PARTY), FIRST_PARTY).await;
    change_on_phone(&f, phone, add(NAME), NAME).await;
    seed_approved(&f, &[CTO, SECOND_ROOT]);

    let mut records = Vec::new();
    let desktop = bind(&f, 81, crate::tests::app_stamp()).await;
    let unpaired = bind(
        &f,
        82,
        ScopeStamp::new(
            crate::tests::reserved("callosum"),
            "device",
            1,
            subc_protocol::scope::ScopeKind::Federated,
        ),
    )
    .await;
    let refused = routed(
        &f,
        unpaired,
        &mut records,
        "unpaired-prepare",
        PREPARE,
        approve_here(CTO, "1.0.0"),
    )
    .await;
    assert_eq!(refused["code"], "caller_forbidden");
    let first = routed(
        &f,
        phone,
        &mut records,
        "phone-prepare",
        PREPARE,
        approve_here(CTO, "1.0.0"),
    )
    .await["result"]
        .clone();
    let second = local(
        &f,
        &mut records,
        "prepare-second-approved-root",
        PREPARE,
        approve_here(SECOND_ROOT, "1.0.0"),
    )
    .await["result"]
        .clone();
    for (review, root) in [(&first, CTO), (&second, SECOND_ROOT)] {
        assert_eq!(review["subject"]["name"], root);
        assert_eq!(review["complete"], true);
        assert_eq!(row(&review["packages"], root)["status"], "present");
        assert!(row(&review["packages"], root)
            .get("approval_here")
            .is_none());
        let dependency = row(&review["packages"], BOARD_TIDY);
        assert_eq!(dependency["status"], "present");
        assert_eq!(dependency["approval_here"], "needed");
        assert_eq!(dependency["parents"], json!([CTO, SECOND_ROOT]));
        assert_eq!(review["sections"][0]["facts"][0]["status"], "present");
        for field in ["needs", "picks", "update"] {
            assert!(review.get(field).is_none());
        }
    }

    let store = f.store();
    let generation = store.generation().unwrap();
    let selection = store.catalog_install_selection().unwrap();
    let applies = apply(&first, "shared-dependency-approval");
    let prompt_count = confirm.calls.lock().unwrap().len();
    let refused = routed(
        &f,
        unpaired,
        &mut records,
        "unpaired-apply",
        APPLY,
        applies.clone(),
    )
    .await;
    assert_eq!(refused["code"], "caller_forbidden");
    assert_eq!(confirm.calls.lock().unwrap().len(), prompt_count);
    let refused = routed(
        &f,
        phone,
        &mut records,
        "phone-legacy-apply-refused",
        APPLY,
        applies.clone(),
    )
    .await;
    assert_eq!(refused["code"], "use_review_apply_checked");
    assert_eq!(confirm.calls.lock().unwrap().len(), prompt_count);
    let reply = routed(
        &f,
        phone,
        &mut records,
        "phone-apply",
        APPLY_CHECKED,
        applies.clone(),
    )
    .await;
    assert_eq!(
        reply["result"],
        json!({"state":"applied","generation":generation,"pin_digest":selection.digest().unwrap()})
    );
    assert_eq!(store.generation().unwrap(), generation);
    assert_eq!(store.catalog_install_selection().unwrap(), selection);
    assert_eq!(
        local(&f, &mut records, "apply-retry", APPLY, applies).await,
        reply
    );
    let confirms = confirm.calls.lock().unwrap().clone();
    assert_eq!(confirms.len(), prompt_count + 1);
    let (operation, summary, route) = confirms.last().unwrap();
    assert_eq!(operation, &None);
    assert_eq!(*route, phone);
    assert!(summary.contains(first["review_digest"].as_str().unwrap()));

    let after = local(
        &f,
        &mut records,
        "second-root-after-shared-approval",
        INSTALLED,
        json!({}),
    )
    .await;
    let rows = &after["result"]["packages"];
    for package in [CTO, SECOND_ROOT, BOARD_TIDY] {
        assert!(row(rows, package).get("approval_here").is_none());
    }
    assert_eq!(row(rows, NAME)["approval_here"], "needed");
    let desktop_review = routed(
        &f,
        desktop,
        &mut records,
        "remote-desktop-prepare",
        PREPARE,
        approve_here(NAME, "1.0.0"),
    )
    .await;
    assert_eq!(
        desktop_review["result"]["subject"]["name"], NAME,
        "{desktop_review}"
    );
    let desktop_applies = apply(&desktop_review["result"], "desktop-approval");
    let applied = routed(
        &f,
        desktop,
        &mut records,
        "remote-desktop-apply",
        APPLY,
        desktop_applies.clone(),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    assert_eq!(
        routed(
            &f,
            phone,
            &mut Vec::new(),
            "desktop-approval-replayed-from-phone",
            APPLY_CHECKED,
            desktop_applies,
        )
        .await,
        applied,
    );
    let confirms = confirm.calls.lock().unwrap().clone();
    assert_eq!(confirms.len(), prompt_count + 2);
    let (operation, summary, route) = confirms.last().unwrap();
    assert_eq!(operation, &None);
    assert_eq!(*route, desktop);
    assert!(summary.ends_with("; on ‹computer a1b2c3d4›, asked from ‹Paired device›"));
    for (case, name, version) in [
        ("already-approved", SECOND_ROOT, "1.0.0"),
        ("first-party", FIRST_PARTY, "1.0.0"),
        ("not-selected", CTO, "2.0.0"),
    ] {
        let refused = local(&f, &mut records, case, PREPARE, approve_here(name, version)).await;
        assert_eq!(refused["code"], "approval_not_needed");
        assert_eq!(refused["detail"], json!({"name":name,"version":version}));
    }
    record_selection_race(&mut records).await;
    record_release_changed_after_prepare(&mut records).await;
    record_dependency_approval(&mut records).await;
    record_target_approval_after_lost_reply(&mut records).await;
    publish("approve-here.json", records);
}

async fn record_selection_race(records: &mut Vec<String>) {
    let V2 { mut f, .. } = approval_fixture().await;
    select_on_phone(&f, NAME).await;
    let desktop = bind(&f, 81, crate::tests::app_stamp()).await;
    let review = routed(
        &f,
        desktop,
        records,
        "prepare-before-selection-change",
        PREPARE,
        approve_here(NAME, "1.0.0"),
    )
    .await["result"]
        .clone();
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let args = apply(&review, "selection-change-during-prompt");
    let (applied, ()) = tokio::join!(on_route(&f, desktop, APPLY, &args), async {
        gate.wait().await;
        replace(&store, Default::default(), "peer-cleared-selection");
        gate.release.notify_one();
    });
    let refused = record(
        "selection-changed-during-prompt",
        APPLY,
        &args,
        applied,
        records,
    );
    assert_eq!(refused["code"], "review_changed");
    assert!(!store
        .catalog_install_has_local_approval(&selection.closure[0])
        .unwrap());
}

async fn record_target_approval_after_lost_reply(records: &mut Vec<String>) {
    let V2 { f: other, .. } = approval_fixture().await;
    select_on_phone(&other, NAME).await;
    seed_approved(&other, &[NAME]);
    let other_rows = review_inventory(&other, records, "other-computer-already-approved").await;
    assert!(row(&other_rows, NAME).get("approval_here").is_none());

    let V2 { f, confirm, .. } = approval_fixture().await;
    f.tools
        .handler
        .health
        .origin
        .set_daemon(Some("second-approval-computer".into()));
    let phone = select_on_phone(&f, NAME).await;
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    let other_selection = other.store().catalog_install_selection().unwrap();
    let pin = &selection.closure[0];
    let other_pin = &other_selection.closure[0];
    assert_eq!(
        (&pin.name, &pin.version),
        (&other_pin.name, &other_pin.version)
    );
    let digests = pin.source.catalog().unwrap();
    let other_digests = other_pin.source.catalog().unwrap();
    assert_eq!(digests.manifest_sha256, other_digests.manifest_sha256);
    assert_eq!(digests.archive_sha256, other_digests.archive_sha256);
    let target_rows = review_inventory(&f, records, "target-computer-still-needs-approval").await;
    assert_eq!(row(&target_rows, NAME)["approval_here"], "needed");
    let prepared = routed(
        &f,
        phone,
        records,
        "phone-prepare-on-target",
        PREPARE,
        approve_here(NAME, "1.0.0"),
    )
    .await;
    assert_eq!(prepared["result"]["subject"]["name"], NAME, "{prepared}");
    let args = apply(&prepared["result"], "target-approval-lost-reply");
    // Capture the server's reply in the trace, but do not use it to settle the apply.
    drop(
        routed(
            &f,
            phone,
            records,
            "target-apply-reply-lost",
            APPLY_CHECKED,
            args,
        )
        .await,
    );
    let status = routed(
        &f,
        phone,
        records,
        "phone-check-lost-apply",
        STATUS,
        json!({"request_key":"target-approval-lost-reply"}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied", "{status}");
    let applied = review_inventory(&f, records, "target-computer-now-approved").await;
    assert!(row(&applied, NAME).get("approval_here").is_none());
    assert_eq!(store.catalog_install_selection().unwrap(), selection);
    assert!(store.catalog_install_has_local_approval(pin).unwrap());
    assert_eq!(confirm.calls.lock().unwrap().last().unwrap().2, phone);
}

async fn record_release_changed_after_prepare(records: &mut Vec<String>) {
    let V2 { f, confirm, .. } = approval_fixture().await;
    let phone = select_on_phone(&f, NAME).await;
    let offered = routed(
        &f,
        phone,
        records,
        "phone-prepare-before-release-change",
        PREPARE,
        approve_here(NAME, "1.0.0"),
    )
    .await;
    assert_eq!(offered["result"]["subject"]["name"], NAME, "{offered}");
    let store = f.store();
    let original = store.catalog_install_selection().unwrap();
    serve_hello_skill_version(&f.registry, "2.0.0");
    change_on_phone(
        &f,
        phone,
        json!({"change":{"update":{"name":NAME,"version":"2.0.0"}},"review":"v2"}),
        "peer-update-release",
    )
    .await;
    assert_eq!(
        store.catalog_install_selection().unwrap().closure[0].version,
        "2.0.0"
    );
    let prompts = confirm.calls.lock().unwrap().len();
    let refused = routed(
        &f,
        phone,
        records,
        "phone-apply-after-release-change",
        APPLY_CHECKED,
        apply(&offered["result"], "stale-release"),
    )
    .await;
    assert_eq!(refused["code"], "review_changed", "{refused}");
    assert_eq!(confirm.calls.lock().unwrap().len(), prompts);
    assert!(!store
        .catalog_install_has_local_approval(&original.closure[0])
        .unwrap());
}

async fn record_dependency_approval(records: &mut Vec<String>) {
    let V2 { f, .. } = approval_fixture().await;
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY]);
    serve_persona_with_flows(&f.registry, SECOND_ROOT, &[BOARD_TIDY]);
    let phone = select_on_phone(&f, CTO).await;
    change_on_phone(&f, phone, add(SECOND_ROOT), SECOND_ROOT).await;
    seed_approved(&f, &[CTO, SECOND_ROOT]);

    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    assert!(!selection.pins.iter().any(|pin| pin.name == BOARD_TIDY));
    let prepared = local(
        &f,
        records,
        "prepare-dependency-only",
        PREPARE,
        approve_here(BOARD_TIDY, "1.0.0"),
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(review["complete"], true, "{prepared}");
    assert_eq!(review["subject"]["name"], BOARD_TIDY);
    assert_eq!(review["packages"].as_array().unwrap().len(), 1);
    let dependency = row(&review["packages"], BOARD_TIDY);
    assert_eq!(dependency["parents"], json!([CTO, SECOND_ROOT]));
    assert_eq!(dependency["approval_here"], "needed");

    let applied = local(
        &f,
        records,
        "apply-dependency-only",
        APPLY,
        apply(review, "dependency-only-approval"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    assert_eq!(store.catalog_install_selection().unwrap(), selection);

    let after = local(
        &f,
        records,
        "inventory-after-dependency-only-approval",
        INSTALLED,
        json!({}),
    )
    .await;
    for package in [CTO, SECOND_ROOT, BOARD_TIDY] {
        assert!(row(&after["result"]["packages"], package)
            .get("approval_here")
            .is_none());
    }
}
