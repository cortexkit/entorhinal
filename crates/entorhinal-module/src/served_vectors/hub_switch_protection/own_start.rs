use super::*;
use subc_client_rs::ModuleHandler;

const KEY: &str = "51515151515151515151515151515151";
const OTHER_KEY: &str = "52525252525252525252525252525252";

#[tokio::test(start_paused = true)]
async fn hub_own_start_move_served_vectors() {
    use hub_move::{ADMIT, CANCEL, COMMITTED};
    let mut hub = HubFixture::new("hub-own-start-vectors").await;
    let own = json!({"request_key":KEY,"target_machine_id":OWN,"own_lists":true});
    for mut request in [own.clone(), own.clone(), own.clone()] {
        match hub.records.len() {
            0 => request["target_machine_id"] = json!(PEER),
            1 => request["target_machine_id"] = Value::Null,
            _ => request["target_must_be_member"] = json!(true),
        }
        hub.call(CALLOSUM, ADMIT, request, Some("invalid_request"))
            .await;
    }
    use entorhinal_core::computer_removal::{RemovalObservation, RemovedBy};
    hub.fixture
        .handler
        .with_store(|store| {
            store.record_removal(
                RemovalObservation::Removed {
                    at_ms: 700,
                    by: RemovedBy::OtherDevice,
                    box_id: Some(OWN.into()),
                },
                true,
            )
        })
        .unwrap();
    hub.call(CALLOSUM, ADMIT, own.clone(), Some("computer_removed"))
        .await;
    hub.fixture
        .handler
        .with_store(|store| store.record_removal(RemovalObservation::InAccount, true))
        .unwrap();
    hub.fixture.handler.with_store(|store| {
        store.apply_entry("fixture", "{}", "test", None, |tx| {
            tx.execute("INSERT INTO hub_recovery_incident(incident_id,fleet_id,hub_id) VALUES('rec',?1,?2)", params![OLD_FLEET, hub.old.id])?;
            Ok(())
        })
    }).unwrap();
    hub.call(CALLOSUM, ADMIT, own.clone(), Some("recovery_open"))
        .await;
    hub.fixture.handler.with_store(|store| {
        store.apply_entry("fixture", "{}", "test", None, |tx| {
            tx.execute("DELETE FROM hub_recovery_incident", [])?;
            tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
                VALUES('00000000000000000000000000000001','agent_0000000000000001','source',?1,'preparing','{}',0,0,0,1,1)", [PEER])?;
            Ok(())
        })
    }).unwrap();
    hub.call(CALLOSUM, ADMIT, own.clone(), Some("agent_move_open"))
        .await;
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute("DELETE FROM agent_move", [])?;
                Ok(())
            })
        })
        .unwrap();
    for _ in 0..2 {
        let reply = hub.call(CALLOSUM, ADMIT, own.clone(), None).await;
        assert_eq!(reply, json!({"admitted":true,"persistent":true}));
    }
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":KEY,"target_machine_id":OWN}),
        Some("request_key_reused"),
    )
    .await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":KEY,"target_hub_id":null}),
        None,
    )
    .await;
    let pinned = json!({"request_key":KEY,"target_hub_id":hub.old.id});
    hub.call(CALLOSUM, COMMITTED, pinned.clone(), None).await;
    hub.call(CALLOSUM, COMMITTED, pinned, None).await;
    assert!(hub
        .fixture
        .handler
        .with_store(|store| store.hub_move_held(i64::MAX))
        .unwrap());
    hub.call(CALLOSUM, CANCEL, json!({"request_key":KEY}), None)
        .await;
    hub.call(CALLOSUM, ADMIT, own, Some("request_key_reused"))
        .await;
    hub.publish("hub-move-v1", "own-start.json");
}

#[tokio::test(start_paused = true)]
async fn hub_own_start_leave_served_vectors() {
    use hub_move::{ADMIT, CANCEL, COMMITTED};
    let mut hub = HubFixture::new("hub-own-start-leave-vectors").await;
    hub.peer("member.admitted", 2);
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO hub_membership VALUES(3,'member.admitted',?1)",
                    [json!({"box_id":"cd".repeat(16)}).to_string()],
                )?;
                tx.execute("UPDATE identity_log_state SET last_applied_position=3", [])?;
                Ok(())
            })
        })
        .unwrap();
    let selected = hub.selected.clone();
    hub.observe(&selected);
    hub.movement()
        .set_join_target(Some(crate::hub_join::Target {
            hub: selected,
            fleet: SELECTED_FLEET.into(),
            old_fleet: OLD_FLEET.into(),
        }))
        .unwrap();
    hub.call(
        CALLOSUM,
        "hub.leave_preview",
        json!({}),
        Some("hub_has_other_members"),
    )
    .await;
    let preview = hub
        .call(
            CALLOSUM,
            "hub.leave_preview",
            json!({"own_lists":true}),
            None,
        )
        .await;
    let join_id = preview["join_id"].as_str().unwrap().to_owned();
    assert!(entorhinal_catalog::is_hex(&join_id, 32));
    hub.aliases
        .push((join_id.clone(), "53535353535353535353535353535353".into()));
    let request =
        json!({"request_key":KEY,"target_machine_id":OWN,"own_lists":true,"join_id":join_id});
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":OTHER_KEY,"target_machine_id":OWN,"own_lists":true}),
        Some("join_report_changed"),
    )
    .await;
    hub.call(CALLOSUM, ADMIT, json!({"request_key":OTHER_KEY,"target_machine_id":OWN,"own_lists":true,"join_id":"54".repeat(16)}), Some("join_report_changed")).await;
    hub.call(CALLOSUM, ADMIT, request.clone(), None).await;
    hub.call(CALLOSUM, ADMIT, request.clone(), None).await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":KEY,"target_hub_id":null}),
        None,
    )
    .await;
    assert!(hub.movement().join_target().is_none());
    hub.call(CALLOSUM, CANCEL, json!({"request_key":KEY}), None)
        .await;
    let mut ended = request.clone();
    ended["request_key"] = json!(OTHER_KEY);
    hub.call(CALLOSUM, ADMIT, ended, Some("no_join_pending"))
        .await;
    hub.publish("hub-leave-v1", "own-start.json");
}

#[tokio::test(start_paused = true)]
async fn hub_own_start_health_served_vectors() {
    let hub = HubFixture::new("hub-own-start-health").await;
    let mut records = Vec::new();
    for (error, code) in [
        (None, "hub_seeding"),
        (Some(crate::hub_restore::BUS_UPDATE), "own_start_bus_update"),
        (
            Some(crate::hub_restore::VAULT_UPDATE),
            "own_start_vault_update",
        ),
        (Some("hub_in_use"), "hub_in_use"),
        (Some("fleet_epoch_capacity"), "fleet_epoch_capacity"),
    ] {
        let error = error.map(|code| crate::HandlerError::new(code, "fixture"));
        crate::hub_restore::observe_own(&hub.fixture.handler.health, error.as_ref());
        let health = hub.fixture.handler.health().await;
        assert_eq!(health.detail.as_deref(), Some(code));
        records.push(format!(
            "  {}",
            json!({"detail":health.detail,"summary":health.summary})
        ));
    }
    published_file("hub-move-v1", "own-start-health.json", records);
}

#[tokio::test(start_paused = true)]
async fn hub_own_start_cancelled_admission_leaves_the_join_for_key_fetch() {
    use entorhinal_core::hub_join::HubStartup;
    use hub_move::{ADMIT, CANCEL};

    let mut hub = HubFixture::new("hub-own-start-cancel-review").await;
    let vault = Arc::new(Vault::default());
    hub.movement().join_keys.set(Arc::new(
        crate::fleet_record::join_keys::VaultJoinKeys::new(vault.clone()),
    ));
    hub.observe(&hub.selected);
    hub.detect_join();
    let store = hub
        .fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    store
        .begin_hub_join(&hub.selected.id, SELECTED_FLEET, OLD_FLEET, &json!({}))
        .unwrap();
    let preview = hub
        .call(
            CALLOSUM,
            "hub.leave_preview",
            json!({"own_lists":true}),
            None,
        )
        .await;
    let request = json!({"request_key":KEY,"target_machine_id":OWN,"own_lists":true,"join_id":preview["join_id"]});
    hub.call(CALLOSUM, ADMIT, request.clone(), None).await;
    assert_eq!(*vault.dropped.lock().unwrap(), [SELECTED_FLEET]);
    assert!(matches!(
        store.hub_startup_checkpoint().unwrap(),
        HubStartup::Normal
    ));
    hub.call(CALLOSUM, CANCEL, json!({"request_key":KEY}), None)
        .await;
    let HubStartup::Join(pending) = store.hub_startup_checkpoint().unwrap() else {
        panic!("the join worker must resume the saved join and fetch its keys again");
    };
    assert_eq!(pending.fleet_id, SELECTED_FLEET);
    assert_eq!(pending.step, 0);
    assert_eq!(hub.movement().join_target().unwrap().fleet, SELECTED_FLEET);
    store.advance_hub_join(0, 1).unwrap();
    let mut next = request;
    next["request_key"] = json!(OTHER_KEY);
    hub.call(CALLOSUM, ADMIT, next, Some("join_not_cancellable"))
        .await;
    assert_eq!(vault.dropped.lock().unwrap().len(), 1);
    hub.alias(&preview["join_id"]);
    hub.publish("hub-leave-v1", "own-start-cancel-admission.json");
}
