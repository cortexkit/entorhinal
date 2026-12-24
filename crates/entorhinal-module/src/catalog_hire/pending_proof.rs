//! The computer keeps one approved install review pending until its generation
//! activates, and refuses other reviews with disclosures until then.
use super::*;

const SECOND: &str = "@cortexkit/second-persona";
const PERSONA_FACTS: &str = r#"{"ok":true,"card_section":"Persona","card_facts":{"reads":true}}"#;

async fn facts_fixture() -> Fixture {
    let f = fixture().await;
    serve_persona(&f, SECOND, true);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        serde_json::from_str(PERSONA_FACTS).unwrap();
    f
}

fn agent_id(number: u8) -> String {
    format!("agent_5f000000000001{number:02}")
}

/// Prepares and creates a hire the person approved. Returns the create outcome.
async fn hire_persona(f: &Fixture, package: &str, number: u8) -> HandlerOutcome {
    let id = agent_id(number);
    let mut prepare = request(package, &format!("prepare-{number}"), Some(&id));
    prepare["review"] = json!("v2");
    let review = offered(f, prepare).await;
    let mut create = create(&review, &format!("create-{number}"));
    create["name"] = json!(format!("Catalog hire {number}"));
    create["install"].as_object_mut().unwrap().remove("ask_id");
    if review["already"] == json!(true) {
        create["agent_id"] = review["agent_id"].clone();
        create["install"] = json!({"persona": review["persona"]});
    }
    hire(f, "agent.create", create).await
}

async fn installed(f: &Fixture, package: &str, number: u8) {
    let created = result(hire_persona(f, package, number).await);
    assert_eq!(created["install"]["state"], "installed", "{created}");
    assert_eq!(created["agent"]["agent_id"], agent_id(number));
}

fn pending(f: &Fixture) -> Option<String> {
    f.store().catalog_pending_install_card().unwrap()
}

async fn reconcile(f: &Fixture, id: &'static str) -> bool {
    f.tools
        .handler
        .install_work()
        .reconcile(|| Ok(id.into()), clock())
        .await
        .unwrap()
}

async fn activate(f: &Fixture, id: &'static str) {
    assert!(reconcile(f, id).await);
    let acked = result(
        f.op(
            crate::tests::reserved("prefrontal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":id}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");
}

fn leave_stuck_row(db: &rusqlite::Connection) {
    db.execute(
        "INSERT INTO catalog_install_pending_proof VALUES(1,?1,'1.0.0','left-behind')",
        [PERSONA],
    )
    .unwrap();
}

#[tokio::test]
async fn catalog_hire_of_a_new_persona_holds_the_pending_review_until_activation() {
    let mut f = facts_fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    installed(&f, PERSONA, 1).await;
    let first = pending(&f).expect("a new persona waits for activation");
    assert_eq!(
        error_code(hire_persona(&f, SECOND, 2).await),
        "install_review_pending"
    );
    assert_eq!(pending(&f), Some(first));
    activate(&f, "first").await;
    assert_eq!(pending(&f), None);

    installed(&f, PERSONA, 3).await;
    assert_eq!(pending(&f), None);
    let rehire = f
        .store()
        .catalog_hire_prepare_request("prepare-3")
        .unwrap()
        .and_then(|row| row.outcome)
        .expect("rehiring an active persona saves an installed offer");
    assert_eq!(rehire["already"], json!(true), "{rehire}");

    assert!(!reconcile(&f, "unneeded").await);
    installed(&f, SECOND, 4).await;
    assert!(pending(&f).is_some());
}

#[tokio::test]
async fn catalog_hire_prepare_v2_already_while_pending_proof_awaits_activation() {
    let mut f = facts_fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    installed(&f, PERSONA, 1).await;
    assert!(reconcile(&f, "first-ready").await);
    let generations = f.store().catalog_install_generations().unwrap();
    assert_eq!(generations.len(), 1);
    assert_eq!(generations[0].0.state, "ready");
    let held = pending(&f).expect("consumer facts keep the first review pending until activation");

    // A second Fonso hiring the same persona gets the installed offer immediately,
    // without asking consumers that are still activating the first generation.
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":false,"refusals":[{"reason":"still activating"}]});
    f.consumers.consumer.calls.lock().unwrap().clear();
    let mut prepare = request(PERSONA, "prepare-already-pending", Some(&agent_id(2)));
    prepare["review"] = json!("v2");
    let already = result(hire(&f, METHOD, prepare).await);
    assert_eq!(
        already,
        json!({
            "agent_id": agent_id(2),
            "already": true,
            "persona": {"name": PERSONA, "version": "1.0.0"},
        })
    );
    assert!(f
        .consumers
        .consumer
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(method, _)| method != "catalog_consumer.check"));

    // A different persona is not in the local generation, so its hire still waits
    // for the pending review to activate.
    *f.consumers.consumer.check_reply.lock().unwrap() =
        serde_json::from_str(PERSONA_FACTS).unwrap();
    assert_eq!(
        error_code(hire_persona(&f, SECOND, 4).await),
        "install_review_pending"
    );
    assert_eq!(pending(&f).as_deref(), Some(held.as_str()));
}

#[tokio::test]
async fn catalog_install_target_reconcile_clears_a_review_left_for_an_active_persona() {
    let f = facts_fixture().await;
    installed(&f, PERSONA, 1).await;
    activate(&f, "first").await;
    leave_stuck_row(&rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap());
    assert!(pending(&f).is_some());
    assert!(!reconcile(&f, "unneeded").await);
    assert_eq!(pending(&f), None);
    installed(&f, SECOND, 2).await;
}

#[tokio::test]
async fn catalog_install_target_startup_clears_a_left_over_review_only_in_a_local_store() {
    const HERE: &str = "22222222222222222222222222222222";
    const ELSEWHERE: &str = "11111111111111111111111111111111";
    let f = facts_fixture().await;
    installed(&f, PERSONA, 1).await;
    activate(&f, "first").await;
    for (origin, foreign) in [(HERE, false), (ELSEWHERE, true)] {
        let (dir, descriptor) = crate::tests::scratch_descriptor("left-over-review");
        let path = dir.join("store.db");
        rusqlite::Connection::open(f.tools.root.join("store.db"))
            .unwrap()
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        leave_stuck_row(&db);
        db.execute("DELETE FROM store_origin", []).unwrap();
        db.execute("INSERT INTO store_origin VALUES(?1,1)", [origin])
            .unwrap();
        let revision = || {
            db.query_row("SELECT revision FROM catalog_install_marker", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
        };
        let before = revision();

        let handler = crate::ProjectsHandler::with_runtime("left-over-review".into(), clock);
        let mut ack = crate::tests::hello_ack(&descriptor);
        ack.machine_id = Some(serde_json::from_value(json!(HERE)).unwrap());
        handler.on_hello_ack(&ack).await;
        // This test's runtime has one thread and the start did not wait, so no
        // background task has run yet: only the start itself can have cleared it.
        let store = handler.store.lock().unwrap().clone().unwrap();
        assert_eq!(store.is_foreign(), foreign);
        assert_eq!(
            store.catalog_pending_install_card().unwrap().as_deref(),
            foreign.then_some("left-behind")
        );
        if foreign {
            assert_eq!(revision(), before);
        } else {
            assert!(revision() > before);
        }
        drop(store);
        drop(db);
        crate::tests::stop_store_tasks(&handler).await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
