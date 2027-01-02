use super::*;
use crate::hub_join::{HISTORY, STATUS};

const RESTARTED_INCARNATION: &str = "fedcba9876543210";

async fn empty_fixture(label: &str) -> Fixture {
    let fixture = Fixture::empty(
        label,
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    );
    fixture.settle_startup_jobs().await;
    fixture
}

async fn sample(fixture: &Fixture, records: &mut Vec<String>) -> Value {
    let request = json!({});
    let outcome = fixture.outcome(DIRECT, HISTORY, request.clone()).await;
    hub_join_vector(HISTORY, request, outcome, None, records)
}

fn seed_join(fixture: &Fixture, status: &Value) {
    let db = Connection::open(fixture.dir.join("store.db")).unwrap();
    db.execute(
        "INSERT INTO hub_join_result(hub_id,report,id_changes,done_at_ms) VALUES(?1,'{}',?2,?3)",
        params![
            status["hub_id"].as_str().unwrap(),
            status["id_changes"].to_string(),
            status["done_at_ms"].as_i64().unwrap(),
        ],
    )
    .unwrap();
}

#[tokio::test]
async fn hub_join_history_served_vectors() {
    let mut records = vec![];
    let empty = empty_fixture("join-history-empty").await;
    assert_eq!(sample(&empty, &mut records).await["joins"], json!([]));
    empty
        .handler
        .with_store(|store| store.record_empty_hub_join(&"ab".repeat(32), 600))
        .unwrap();
    assert_eq!(
        sample(&empty, &mut records).await["joins"][0]["id_changes"],
        json!([])
    );

    // Replay the completed join from the live status sample without requiring
    // NATS to check the history reply on every test runner.
    let status_samples: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/hub-join-v1/join-status.json"
    ))
    .unwrap();
    let status = &status_samples.as_array().unwrap().last().unwrap()["reply"]["result"];
    assert_eq!(status["state"], "done");
    let mixed = empty_fixture("join-history-mixed").await;
    seed_join(&mixed, status);
    assert_eq!(
        sample(&mixed, &mut records).await["joins"][0]["id_changes"],
        status["id_changes"]
    );

    let mut chained = empty_fixture("join-history-chained").await;
    seed_join(
        &chained,
        &json!({"hub_id":"cd".repeat(32),"done_at_ms":700,"id_changes":[
            {"kind":"project","old_id":"pj-0000000000000001","new_id":"pj-0000000000000002"}
        ]}),
    );
    seed_join(
        &chained,
        &json!({"hub_id":"ef".repeat(32),"done_at_ms":800,"id_changes":[
            {"kind":"project","old_id":"pj-0000000000000002","new_id":"pj-0000000000000003"}
        ]}),
    );
    let before = sample(&chained, &mut records).await;
    let restarted = ProjectsHandler::with_runtime(RESTARTED_INCARNATION.into(), || 700);
    drop(std::mem::replace(&mut chained.handler, restarted));
    *chained.handler.store.lock().unwrap() =
        Some(RegistryStore::open(&chained.descriptor).unwrap());
    chained.handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let after = sample(&chained, &mut records).await;
    assert_eq!(before["joins"], after["joins"]);
    assert_eq!(before["incarnation"], INCARNATION);
    assert_eq!(after["incarnation"], RESTARTED_INCARNATION);

    published_file("hub-join-v1", "join-history.json", records);
}

#[tokio::test]
async fn hub_join_history_rejects_unknown_fields_like_status() {
    let fixture = empty_fixture("join-history-extra-params").await;
    let params = json!({"unexpected":true});
    let status = refusal(fixture.outcome(DIRECT, STATUS, params.clone()).await);
    let history = refusal(fixture.outcome(DIRECT, HISTORY, params).await);
    assert_eq!(history["code"], "invalid_params");
    assert_eq!(history, status);
    let extra = fixture
        .outcome(
            DIRECT,
            HISTORY,
            json!({"restored_from":true,"unexpected":true}),
        )
        .await;
    assert_eq!(refusal(extra), status);
    for wrong_type in [json!(null), json!("true")] {
        let invalid = fixture
            .outcome(DIRECT, HISTORY, json!({"restored_from":wrong_type}))
            .await;
        assert_eq!(refusal(invalid)["code"], "invalid_params");
    }
}

const SOURCE: &str = "00000000000000000000000000000001";

fn restored_entry() -> Value {
    json!({"machine_id": SOURCE, "joins": [{
        "seq": 1,
        "hub_id": "cd".repeat(32),
        "id_changes": [{"kind":"project","old_id":"pj-0000000000000001","new_id":"pj-0000000000000002"}],
        "done_at_ms": 700
    }]})
}

#[tokio::test]
async fn hub_join_history_restored_served_vectors() {
    let mut records = vec![];
    for (label, own, restored) in [
        ("whole-takeover", false, true),
        ("same-group", true, true),
        ("own-backup", true, false),
    ] {
        let fixture = empty_fixture(label).await;
        if own {
            seed_join(
                &fixture,
                &json!({"hub_id":"ab".repeat(32),"done_at_ms":600,"id_changes":[]}),
            );
        }
        if restored {
            let entries = vec![restored_entry()];
            entorhinal_core::restored_joins::write(
                &fixture.dir.join(entorhinal_core::restored_joins::FILE),
                serde_json::from_value(json!(entries)).unwrap(),
            )
            .unwrap();
        }
        let request = json!({"restored_from":true});
        let outcome = fixture.outcome(DIRECT, HISTORY, request.clone()).await;
        let opt_in = hub_join_vector(HISTORY, request, outcome, None, &mut records);
        assert_eq!(
            opt_in["restored_from"],
            if restored {
                json!([restored_entry()])
            } else {
                json!([])
            }
        );
        let plain = sample(&fixture, &mut records).await;
        assert_eq!(plain["joins"], opt_in["joins"]);
        assert!(plain.get("restored_from").is_none());
        let HandlerOutcome::Response(omitted) = fixture.outcome(DIRECT, HISTORY, json!({})).await
        else {
            panic!("history request failed");
        };
        let HandlerOutcome::Response(disabled) = fixture
            .outcome(DIRECT, HISTORY, json!({"restored_from":false}))
            .await
        else {
            panic!("explicitly disabling restored history failed");
        };
        assert_eq!(disabled, omitted);
    }
    published_file("hub-join-v1", "join-history-restored.json", records);
}

#[tokio::test]
async fn hub_join_history_ignores_unreadable_or_newer_restored_joins() {
    let fixture = empty_fixture("join-history-unreadable-restored").await;
    let path = fixture.dir.join(entorhinal_core::restored_joins::FILE);
    for bytes in [
        "not JSON".into(),
        json!({"v": 2, "restored_from": [restored_entry()]}).to_string(),
    ] {
        std::fs::write(&path, bytes).unwrap();
        let request = json!({"restored_from":true});
        let outcome = fixture.outcome(DIRECT, HISTORY, request.clone()).await;
        let history = hub_join_vector(HISTORY, request, outcome, None, &mut vec![]);
        assert_eq!(history["restored_from"], json!([]));
    }
}
