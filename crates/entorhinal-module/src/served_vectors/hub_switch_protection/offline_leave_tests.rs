use super::*;
use hub_leave::{ABORT, FINALIZE, PREPARE, PREVIEW};

const CASES: &str = include_str!("../../../tests/fixtures/hub-leave-v1/callosum-cases.json");

fn status(hub: &HubFixture, value: Value) {
    *hub.movement().leave_hub_status.lock().unwrap() = Some(value);
}

fn provide_vault(hub: &HubFixture) -> Arc<Vault> {
    let vault = Arc::new(Vault::default());
    hub.movement().join_keys.set(Arc::new(
        crate::fleet_record::join_keys::VaultJoinKeys::new(vault.clone()),
    ));
    vault
}

async fn commit_choice(hub: &mut HubFixture) {
    let key = "82".repeat(16);
    hub.call(
        CALLOSUM,
        hub_move::ADMIT,
        json!({"request_key":key,"target_machine_id":null}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        hub_move::COMMITTED,
        json!({"request_key":key,"target_hub_id":hub.selected.id}),
        None,
    )
    .await;
    hub.records.clear();
}

#[tokio::test]
async fn hub_leave_replays_connected_devices_offline_cases() {
    let cases: Value = serde_json::from_str(CASES).unwrap();
    let offline = &cases["cases"]["target_unreachable_without_fleet_id"];
    let not_ready = &cases["cases"]["hub_not_ready_before_question"];
    let selected =
        crate::hub_transport::configured::decode_status(offline["hub_status_reply"].clone())
            .unwrap();
    let old = HubRef {
        id: offline["leave_preview_reply"]["result"]["installed_hub_id"]
            .as_str()
            .unwrap()
            .into(),
        generation: 2,
    };
    let mut hub = HubFixture::with_hubs("hub-leave-offline-replay", old, selected).await;
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute_batch(
                    "UPDATE identity_log_state SET hub_log_base=8,last_applied_position=9;
            UPDATE hub_log_entry SET position=9; UPDATE hub_log_writer SET position=9;
            UPDATE hub_membership SET position=9;",
                )
            })
        })
        .unwrap();
    let vault = provide_vault(&hub);
    commit_choice(&mut hub).await;

    status(&hub, not_ready["hub_status_reply"].clone());
    let error = not_ready["error"]["code"].as_str();
    for call in own_calls(not_ready) {
        hub.call(
            CALLOSUM,
            call["method"].as_str().unwrap(),
            call["params"].clone(),
            error,
        )
        .await;
    }
    published_file(
        "hub-leave-v1",
        "hub-not-ready.json",
        std::mem::take(&mut hub.records),
    );

    status(&hub, offline["hub_status_reply"].clone());
    let mut join_id = Value::Null;
    let mut reservation_id = Value::Null;
    for call in own_calls(offline) {
        let method = call["method"].as_str().unwrap();
        let mut params = call["params"].clone();
        match method {
            PREVIEW => {
                let mut reply = hub.call(CALLOSUM, method, params, None).await;
                join_id = reply["join_id"].clone();
                hub.alias(&join_id);
                reply["join_id"] = offline["leave_preview_reply"]["result"]["join_id"].clone();
                assert_eq!(reply, offline["leave_preview_reply"]["result"]);
            }
            PREPARE => {
                assert!(params.get("fleet_id").is_none());
                params["join_id"] = join_id.clone();
                let reservation = hub.call(CALLOSUM, method, params, None).await;
                assert_eq!(reservation["installed_hub_id"], hub.old.id);
                reservation_id = reservation["reservation_id"].clone();
                hub.alias(&reservation_id);
            }
            FINALIZE => {
                hub.observe(&hub.old.clone());
                params["reservation_id"] = reservation_id.clone();
                assert_eq!(
                    hub.call(CALLOSUM, method, params, None).await,
                    offline["reply"]
                );
            }
            _ => panic!("unexpected call in the recording: {method}"),
        }
    }
    assert!(vault.dropped.lock().unwrap().is_empty());
    assert!(!hub
        .fixture
        .handler
        .with_store(|store| store.hub_move_held(i64::MAX))
        .unwrap());
    hub.publish("hub-leave-v1", "target-unreachable.json");
}

fn own_calls(case: &Value) -> impl Iterator<Item = &Value> {
    case["provider_calls"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|call| {
            call["method"]
                .as_str()
                .is_some_and(|method| hub_leave::METHODS.contains(&method))
        })
}

#[tokio::test]
async fn hub_leave_binds_generation_fleet_presence_and_store() {
    let mut hub = HubFixture::new("hub-leave-offline-review").await;
    provide_vault(&hub);
    commit_choice(&mut hub).await;
    hub.observe(&hub.selected.clone());
    let original = hub.call(CALLOSUM, PREVIEW, json!({}), None).await;
    assert!(original.get("fleet_id").is_none());
    let key = "83".repeat(16);
    let prepare = prepare_request(original.clone(), &key);
    let mut wrong_hub = prepare.clone();
    wrong_hub["hub_id"] = json!("af".repeat(32));
    hub.call(CALLOSUM, PREPARE, wrong_hub, Some("join_report_changed"))
        .await;
    let mut with_fleet = prepare.clone();
    with_fleet["fleet_id"] = json!(SELECTED_FLEET);
    hub.call(CALLOSUM, PREPARE, with_fleet, Some("join_report_changed"))
        .await;
    let mut null = prepare.clone();
    null["fleet_id"] = Value::Null;
    hub.call(CALLOSUM, PREPARE, null, Some("invalid_request"))
        .await;

    let newer = HubRef {
        id: hub.selected.id.clone(),
        generation: hub.selected.generation + 1,
    };
    configure_hub(hub.movement(), &newer);
    hub.call(
        CALLOSUM,
        PREPARE,
        prepare.clone(),
        Some("join_report_changed"),
    )
    .await;
    configure_hub(hub.movement(), &hub.selected);
    hub.fixture
        .handler
        .with_store(|store| store.apply_entry("fixture", "{}", "test", None, |_| Ok(())))
        .unwrap();
    hub.call(CALLOSUM, PREPARE, prepare, Some("join_report_changed"))
        .await;

    let offline = hub.call(CALLOSUM, PREVIEW, json!({}), None).await;
    hub.detect_join();
    hub.call(
        CALLOSUM,
        PREPARE,
        prepare_request(offline, &key),
        Some("join_report_changed"),
    )
    .await;
    let known = hub.call(CALLOSUM, PREVIEW, json!({}), None).await;
    assert_eq!(known["fleet_id"], SELECTED_FLEET);
    let mut omitted = prepare_request(known.clone(), &key);
    omitted.as_object_mut().unwrap().remove("fleet_id");
    hub.call(CALLOSUM, PREPARE, omitted, Some("join_report_changed"))
        .await;
    let reservation = hub
        .call(CALLOSUM, PREPARE, prepare_request(known, &key), None)
        .await;
    let finalize = json!({"request_key":key,"reservation_id":reservation["reservation_id"]});
    configure_hub(hub.movement(), &newer);
    hub.call(
        CALLOSUM,
        FINALIZE,
        finalize.clone(),
        Some("join_report_changed"),
    )
    .await;
    configure_hub(
        hub.movement(),
        &HubRef {
            id: "af".repeat(32),
            generation: newer.generation,
        },
    );
    hub.call(CALLOSUM, FINALIZE, finalize, Some("join_report_changed"))
        .await;
    hub.call(CALLOSUM, ABORT, json!({"request_key":key}), None)
        .await;
}
