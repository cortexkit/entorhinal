use super::*;
use crate::hub_identity_log::SharedLog;
use crate::restore_ops::{fixtures, TAKE_ALL, TAKE_CHECK};
use cortexkit_restore::{
    plan::{LostComputer, LostHere},
    run::{Phase, Step},
    What,
};

#[path = "own_snapshot_tests.rs"]
mod own_snapshot_tests;

fn backup_step(rig: &IdentityRig) -> Step {
    let a = rig
        .a
        .handler
        .store
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .store_folder()
        .to_owned();
    let b = rig
        .b
        .handler
        .store
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .store_folder()
        .to_owned();
    crate::restore_cli::fleet_fixtures::snapshot_step(
        &b.join("restore-handoff"),
        &b.join("restore-undo"),
        &b,
        &a.join("store.db"),
        Some(A),
        Phase::Check,
    )
}

async fn served(rig: &IdentityRig, method: &str) -> HandlerOutcome {
    rig.b
        .handler
        .handle_served_request(&body(method, json!({"restore_run": RUN})), ROUTE)
        .await
}

#[tokio::test]
async fn joined_restore_served_take_requires_the_confirmed_current_inventory() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    configure(&rig, Arc::default()).await;
    let local = append_create(&rig, &rig.b, AgentOperation::create(1, "Local".into())).await;
    claim(&rig, &local, 0, B, record(B, B, 1, false)).await;
    let lost = append_create(&rig, &rig.a, AgentOperation::create(2, "Lost".into())).await;
    claim(&rig, &lost, 0, A, record(A, A, 1, false)).await;
    let snapshot = backup_step(&rig);
    let prepared_db = snapshot
        .folder
        .as_ref()
        .unwrap()
        .join("store-entry/snapshot.sqlite");
    let connection = rusqlite::Connection::open(prepared_db).unwrap();
    connection
        .execute(
            "UPDATE identity_log_state SET installed_hub_id='synthetic-hub'",
            [],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO member_name(author,display_name) VALUES(?1,'Kitchen table')",
            [C],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO hub_membership SELECT hub_log_base + 1,'member.key',?1
                        FROM identity_log_state",
            [json!({"box_id": C}).to_string()],
        )
        .unwrap();
    drop(connection);
    let plan_for = |phase, lost_here| {
        fixtures::reply(
            RUN,
            Step {
                phase,
                ..snapshot.clone()
            },
            Some(LostComputer {
                machine_id: A.into(),
                ..Default::default()
            }),
            true,
            lost_here,
        )
    };
    let run = Arc::new(fixtures::TestRun(std::sync::Mutex::new(plan_for(
        Phase::Check,
        vec![],
    ))));
    let mut before_join = ProjectsHandler::with_runtime(B.into(), || 700);
    let before_join_dir = snapshot
        .folder
        .as_ref()
        .unwrap()
        .with_file_name("before-join");
    *before_join.store.lock().unwrap() = Some(crate::restore_cli::fleet_fixtures::fleet_fixture(
        &before_join_dir,
        B,
        "different-fleet",
        &[(B, None, false)],
    ));
    bind(&before_join, subc_protocol::Principal::Direct);
    before_join.with_restore_run_client(run.clone());
    let refused = before_join
        .handle_served_request(&body(TAKE_CHECK, json!({"restore_run": RUN})), ROUTE)
        .await;
    assert!(
        matches!(refused, HandlerOutcome::ErrorWithDetail { code, detail, .. }
        if code == "connect_first" && detail["values"]["names"] == json!(["Kitchen table"]))
    );
    // The replacement now has the chosen fleet's replayed store and live hub connection.
    rig.b.handler.with_restore_run_client(run.clone());
    remove_lost_member(&rig).await;
    let sequence = rig.stream.info().await.unwrap().state.last_sequence;
    *run.0.lock().unwrap() = plan_for(Phase::Place, vec![]);
    assert_eq!(error(served(&rig, TAKE_ALL).await), "plan_changed");

    let row = |name: &str| {
        LostHere::from_all(What::FONSOS, vec![local.clone()], Some(vec![name.into()])).unwrap()
    };
    *run.0.lock().unwrap() = plan_for(Phase::Place, vec![row("Previous name")]);
    assert_eq!(error(served(&rig, TAKE_ALL).await), "plan_changed");
    assert_eq!(
        rig.stream.info().await.unwrap().state.last_sequence,
        sequence
    );

    *run.0.lock().unwrap() = plan_for(Phase::Check, vec![row("Local")]);
    let check = result(served(&rig, TAKE_CHECK).await);
    assert_eq!(check["comes_back"], json!([{"what":"fonsos", "count":1}]));
    assert_eq!(check["here_now"][0]["ids"], json!([local]));
    assert_eq!(
        rig.stream.info().await.unwrap().state.last_sequence,
        sequence
    );
    *run.0.lock().unwrap() = plan_for(Phase::Place, vec![row("Local")]);
    let place = result(served(&rig, TAKE_ALL).await);
    assert_eq!(place["retired"], json!([local]));
    assert_eq!(place["taken"], json!([lost]));
    assert_eq!(place["comes_back"], check["comes_back"]);
}

#[tokio::test]
async fn joined_restore_served_take_refuses_a_fonso_that_was_not_made_here() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    configure(&rig, Arc::default()).await;
    let cut = append_create(&rig, &rig.b, AgentOperation::create(1, "Cut".into())).await;
    let mut cut_record = record(B, B, 1, false);
    cut_record["cut_id"] = json!("22".repeat(16));
    claim(&rig, &cut, 0, B, cut_record).await;
    let row =
        LostHere::from_all(What::FONSOS, vec![cut.clone()], Some(vec!["Cut".into()])).unwrap();
    rig.a
        .log
        .catch_up(Instant::now() + Duration::from_secs(8))
        .await
        .unwrap();
    let snapshot = backup_step(&rig);
    let run = fixtures::reply(
        RUN,
        Step {
            phase: Phase::Place,
            ..snapshot
        },
        Some(LostComputer {
            machine_id: A.into(),
            ..Default::default()
        }),
        true,
        vec![row],
    );
    rig.b
        .handler
        .with_restore_run_client(Arc::new(fixtures::TestRun(std::sync::Mutex::new(run))));
    let outcome = served(&rig, TAKE_ALL).await;
    assert!(
        matches!(outcome, HandlerOutcome::ErrorWithDetail { code, detail, .. }
        if code == "fonso_not_made_here" && detail["ids"] == json!([cut]))
    );
}

#[tokio::test]
async fn joined_restore_without_lost_computer_takes_over_from_the_backup_origin() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    configure(&rig, Arc::default()).await;
    let other = append_create(&rig, &rig.a, AgentOperation::create(2, "Other".into())).await;
    claim(&rig, &other, 0, A, record(A, A, 1, false)).await;
    let mut snapshot = backup_step(&rig);
    let mut prepared = cortexkit_restore::folder::Handoff::open(
        snapshot.folder.as_ref().unwrap(),
        crate::MODULE_ID,
    )
    .unwrap();
    prepared.computer = None;
    let snapshot_db = snapshot
        .folder
        .as_ref()
        .unwrap()
        .join("store-entry/snapshot.sqlite");
    let conn = rusqlite::Connection::open(snapshot_db).unwrap();
    conn.execute("DELETE FROM store_origin", []).unwrap();
    conn.execute("INSERT INTO store_origin VALUES(?1,10)", [A])
        .unwrap();
    drop(conn);
    prepared.write(snapshot.folder.as_ref().unwrap()).unwrap();
    snapshot.document_sha256 = Some(
        cortexkit_restore::folder::Handoff::open(
            snapshot.folder.as_ref().unwrap(),
            crate::MODULE_ID,
        )
        .unwrap()
        .document_sha256()
        .unwrap(),
    );
    remove_lost_member(&rig).await;
    let plan_for = |phase| {
        fixtures::reply(
            RUN,
            Step {
                phase,
                ..snapshot.clone()
            },
            None,
            true,
            vec![],
        )
    };
    let run = Arc::new(fixtures::TestRun(std::sync::Mutex::new(plan_for(
        Phase::Check,
    ))));
    rig.b.handler.with_restore_run_client(run.clone());

    let check = result(served(&rig, TAKE_CHECK).await);
    assert_eq!(check["comes_back"], json!([{"what":"fonsos", "count":1}]));
    assert_eq!(check["here_now"], json!([]));

    *run.0.lock().unwrap() = plan_for(Phase::Place);
    let place = result(served(&rig, TAKE_ALL).await);
    assert_eq!(place["retired"], json!([]));
    assert_eq!(place["taken"], json!([other]));
    assert_eq!(place["comes_back"], check["comes_back"]);
}
