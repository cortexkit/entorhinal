use super::*;
use crate::{
    door_client::ReleaseOutcome,
    fake_door::RestorePhase,
    two_machine_acceptance::archives::samples::{
        self as archive_samples, call, status as archive_status,
    },
};
use entorhinal_core::agent_waiting::WaitingRow;

const ARCHIVE_MODULES: &[&str] = &["entorhinal", "runner", BROWSER, OPTIONAL];

#[tokio::test(start_paused = true)]
async fn archive_carries_waiting_data_and_restore_respects_fleet_support() {
    drive(Box::pin(carried_archive_round_trip())).await;
}

async fn carried_archive_round_trip() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, ARCHIVE_MODULES);
    let b = world.machine(B, ARCHIVE_MODULES);
    b.set_running(TARGET);
    ready(&a, &b).await;
    advertise_without(&world, &b, &a, &[BROWSER, OPTIONAL], &[]).await;
    until(|| async {
        a.watched_node(B)
            .await
            .is_some_and(|node| !node.participants.iter().any(|p| p.module == BROWSER))
    })
    .await;

    let mut moves = MoveRecords::default();
    let incoming = start(&mut moves, &a, "move-before-archive").await;
    a.drive_to(&incoming, MoveStep::Published).await;
    hand_over(&a, &b, &incoming).await;
    b.drive_to(&incoming, MoveStep::Done).await;
    a.drive_to(&incoming, MoveStep::Released).await;
    claim_ready(&b, "held_here").await;

    let store = b.machine.store();
    let waiting = || store.agent_waiting_rows(AGENT).unwrap();
    let rows = waiting();
    assert_eq!(
        rows.iter().map(|r| r.module.as_str()).collect::<Vec<_>>(),
        [BROWSER, OPTIONAL]
    );
    let streams: Vec<_> = rows
        .iter()
        .flat_map(|row| {
            row.streams.iter().map(|stream| CutItem {
                session_ref: stream.session_ref.clone(),
                stream: format!("reserved:{}", row.module),
                end_offset: stream.end,
                digest: stream.digest.clone(),
                floor: None,
            })
        })
        .collect();
    // The test door needs the local copies that a real move would import.
    for item in &streams {
        b.door.set_stream(item.clone());
    }
    b.set_running(&["entorhinal", "runner", BROWSER]);

    let mut records = Records::default();
    let target_request = json!({"agent_id":AGENT});
    // An older member prevents both moving and archiving this Fonso.
    advertise_without(&world, &a, &b, &[], &[MOVE_WAITING_OP]).await;
    wait_for_advertisement(&b, A, false).await;
    let targets = call(&mut records, &b, DIRECT, TARGETS, target_request.clone()).await;
    assert_eq!(
        targets["result"]["archive_refused"],
        json!({"code":"agent_data_waiting","modules":[BROWSER, OPTIONAL]})
    );
    archive_samples::refuse(
        &mut records,
        &b,
        RELAY,
        ARCHIVE,
        archive_request("older-fleet"),
        "agent_data_waiting",
    )
    .await;
    a.publish_node().await;
    wait_for_advertisement(&b, A, true).await;
    let targets = call(&mut records, &b, DIRECT, TARGETS, target_request.clone()).await;
    assert!(targets["result"].is_object() && targets["result"].get("archive_refused").is_none());

    let cancelled = archive_samples::admit(
        &mut records,
        &b,
        RELAY,
        ARCHIVE,
        archive_request("cancel-carried-archive"),
        "11111111111111111111111111111111",
    )
    .await;
    b.drive_to(&cancelled, MoveStep::Written).await;
    assert_eq!(waiting(), rows, "a written file does not yet own the data");
    let reply = call(
        &mut records,
        &b,
        RELAY,
        ARCHIVE_CANCEL,
        json!({"cut_id":cancelled,"request_key":"cancel"}),
    )
    .await;
    assert_eq!(reply["result"]["state"]["kind"], "cancelling", "{reply}");
    b.drive_to(&cancelled, MoveStep::Aborted).await;
    assert_eq!(waiting(), rows);

    let archive = archive_samples::admit(
        &mut records,
        &b,
        RELAY,
        ARCHIVE,
        archive_request("carry-to-archive"),
        "22222222222222222222222222222222",
    )
    .await;
    b.drive_to(&archive, MoveStep::Written).await;
    let file = b.door.archive(&archive).unwrap();
    for item in &streams {
        assert!(
            file.items.contains(item),
            "archive lost {item:?}: {:?}",
            file.items
        );
    }
    assert_eq!(waiting(), rows);
    b.drive_to(&archive, MoveStep::Done).await;
    assert!(waiting().is_empty());
    assert!(b.participants[BROWSER]
        .wire_calls()
        .iter()
        .all(|(op, _)| op == "agent_data.describe"));

    check_restore(&world, &a, &b, &mut records, &archive, &rows).await;
    drop(store);
    ArchiveMachine::close_all([a, b]).await;
}

async fn wait_for_advertisement(observer: &ArchiveMachine, box_id: &str, readable: bool) {
    until(|| async {
        observer
            .watched_node(box_id)
            .await
            .is_some_and(|node| node.advertises(MOVE_WAITING_OP) == readable)
    })
    .await;
}

async fn check_restore(
    world: &World,
    a: &ArchiveMachine,
    b: &ArchiveMachine,
    records: &mut Records,
    archive: &str,
    rows: &[WaitingRow],
) {
    // The writer's node record no longer advertises waiting support. Even
    // a capable restorer must not proceed, and the file must survive refusal.
    claim_ready(a, "archived").await;
    advertise_without(world, b, a, &[OPTIONAL], &[MOVE_WAITING_OP]).await;
    wait_for_advertisement(a, B, false).await;
    wait_for_advertisement(b, B, false).await;
    let targets = call(records, b, DIRECT, TARGETS, json!({"agent_id":AGENT})).await;
    let advertised_targets = targets["result"]["targets"].as_array().unwrap();
    assert_eq!(advertised_targets.len(), 2);
    for target in advertised_targets {
        assert_eq!(target["can_take"], false, "{target}");
        assert!(target["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!({"kind":"waits_for_module","module":BROWSER})));
    }

    a.set_running(&["entorhinal", "runner", BROWSER]);
    a.participants[BROWSER].set_features(&["carried_import"]);
    let imported_before = calls(a, BROWSER, "agent_data.import").len();
    let refused = archive_samples::admit(
        records,
        a,
        RELAY,
        RESTORE,
        restore_request(archive, "restore-mixed-fleet"),
        "33333333333333333333333333333333",
    )
    .await;
    a.drive_to(&refused, MoveStep::Aborted).await;
    let failure = archive_status(records, a, RESTORE_STATUS, &refused, "failed").await;
    assert_eq!(failure["code"], "agent_data_waiting");
    assert_eq!(failure["detail"]["modules"], json!([BROWSER, OPTIONAL]));
    assert_eq!(
        a.door.restore(&refused).unwrap().phase,
        RestorePhase::Aborted
    );
    assert_eq!(
        b.door.archive(archive).unwrap().outcome,
        Some(ReleaseOutcome::Published)
    );
    assert!(a.row(&refused).claim_take_body.is_none());
    assert_eq!(
        calls(a, BROWSER, "agent_data.import").len(),
        imported_before
    );
    assert!(a
        .machine
        .store()
        .agent_waiting_rows(AGENT)
        .unwrap()
        .is_empty());

    b.publish_node().await;
    wait_for_advertisement(a, B, true).await;
    let restore = archive_samples::admit(
        records,
        a,
        RELAY,
        RESTORE,
        restore_request(archive, "restore-supported-fleet"),
        "44444444444444444444444444444444",
    )
    .await;
    a.drive_to(&restore, MoveStep::Done).await;
    let expected = json!({"kind":"move","agent_id":AGENT,"streams":rows[0].streams});
    for op in [
        "agent_data.diverged",
        "agent_data.import",
        "agent_data.activate",
    ] {
        let requests = calls(a, BROWSER, op);
        let request = requests.last().unwrap();
        assert_eq!(request["cutId"], restore);
        assert_eq!(request["carried"], expected);
        assert!(request.get("sourceCutId").is_none());
    }
    assert!(calls(a, OPTIONAL, "agent_data.import").is_empty());
    let store = a.machine.store();
    let waiting = store.agent_waiting_rows(AGENT).unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].module, OPTIONAL);
    assert_eq!(waiting[0].cut_id, restore);
    assert_eq!(waiting[0].streams, rows[1].streams);

    // The restored waiting row uses the same late import path as a moved row.
    claim_ready(a, "held_here").await;
    a.set_running(ARCHIVE_MODULES);
    a.participants[OPTIONAL].set_features(&["carried_import"]);
    LateImports::default().pass(&a.worker()).await.unwrap();
    let requests = calls(a, OPTIONAL, "agent_data.import");
    let late = requests.last().unwrap();
    assert_eq!(late["cutId"], restore);
    assert_eq!(
        late["carried"],
        json!({"kind":"late","agent_id":AGENT,"streams":rows[1].streams})
    );
    assert!(store.agent_waiting_rows(AGENT).unwrap().is_empty());
}
