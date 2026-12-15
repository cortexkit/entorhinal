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
        .set_daemon(Some("approval-test-computer".into()));
    v2
}

fn approve_here(name: &str, version: &str) -> Value {
    json!({"change":{"approve_here":{"name":name,"version":version}},"review":"v2"})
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
        APPLY,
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
    records.push(format!(
        "  {{\"case\":{case:?},\"op\":{INSTALLED:?},\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}"
    ));
    serde_json::from_str::<Value>(reply).unwrap()["result"]["packages"].clone()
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
    let args = approve_here(CTO, "1.0.0");
    for (kind, route) in [("phone", phone), ("remote-desktop", desktop)] {
        let refused = routed(
            &f,
            route,
            &mut records,
            &format!("{kind}-prepare"),
            PREPARE,
            args.clone(),
        )
        .await;
        assert_local_only(&refused);
    }
    let first = local(
        &f,
        &mut records,
        "prepare-first-approved-root",
        PREPARE,
        args,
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
    for (kind, route) in [("phone", phone), ("remote-desktop", desktop)] {
        let refused = routed(
            &f,
            route,
            &mut records,
            &format!("{kind}-apply"),
            APPLY,
            applies.clone(),
        )
        .await;
        assert_local_only(&refused);
    }
    assert_eq!(confirm.calls.lock().unwrap().len(), prompt_count);
    let reply = local(
        &f,
        &mut records,
        "apply-through-first-root",
        APPLY,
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
    assert_eq!(
        confirms.last().unwrap().0,
        None,
        "must require computer presence"
    );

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
    record_dependency_approval(&mut records).await;
    publish("approve-here.json", records);
}

fn assert_local_only(refused: &Value) {
    assert_eq!(refused["code"], "caller_forbidden");
    assert_eq!(
        refused["detail"],
        json!({"reason":"approve_here_local_only"})
    );
}

async fn record_selection_race(records: &mut Vec<String>) {
    let V2 { mut f, .. } = approval_fixture().await;
    select_on_phone(&f, NAME).await;
    let review = local(
        &f,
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
    let (applied, ()) = tokio::join!(app(&f, APPLY, args.clone()), async {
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
