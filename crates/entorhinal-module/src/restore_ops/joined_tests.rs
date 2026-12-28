use super::*;
use crate::restore_ops::{fixtures, TAKE_ALL, TAKE_CHECK};
use cortexkit_restore::{
    plan::{LostComputer, LostHere},
    run::{Phase, Step},
    What,
};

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
    let plan_for = |phase, lost_here| {
        fixtures::reply(
            RUN,
            Step {
                module: crate::MODULE_ID.into(),
                phase,
                ..Default::default()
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
        Phase::Place,
        vec![],
    ))));
    rig.b.handler.with_restore_run_client(run.clone());
    configure(&rig, Arc::default()).await;
    let local = append_create(&rig, &rig.b, AgentOperation::create(1, "Local".into())).await;
    claim(&rig, &local, 0, B, record(B, B, 1, false)).await;
    let lost = append_create(&rig, &rig.a, AgentOperation::create(2, "Lost".into())).await;
    claim(&rig, &lost, 0, A, record(A, A, 1, false)).await;
    remove_lost_member(&rig).await;
    let sequence = rig.stream.info().await.unwrap().state.last_sequence;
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
    let run = fixtures::reply(
        RUN,
        Step {
            module: crate::MODULE_ID.into(),
            phase: Phase::Place,
            ..Default::default()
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
async fn joined_restore_without_lost_computer_succeeds_without_taking_or_retiring_fonsos() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let plan_for = |phase| {
        fixtures::reply(
            RUN,
            Step {
                module: crate::MODULE_ID.into(),
                phase,
                ..Default::default()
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
    configure(&rig, Arc::default()).await;
    let local = append_create(&rig, &rig.b, AgentOperation::create(1, "Local".into())).await;
    claim(&rig, &local, 0, B, record(B, B, 1, false)).await;
    let other = append_create(&rig, &rig.a, AgentOperation::create(2, "Other".into())).await;
    claim(&rig, &other, 0, A, record(A, A, 1, false)).await;
    let sequence = rig.stream.info().await.unwrap().state.last_sequence;

    let check = result(served(&rig, TAKE_CHECK).await);
    assert_eq!(check["unknown_source"], json!(true));
    assert_eq!(check["comes_back"], json!([]));
    assert_eq!(check["here_now"], json!([]));

    *run.0.lock().unwrap() = plan_for(Phase::Place);
    let place = result(served(&rig, TAKE_ALL).await);
    assert_eq!(place["unknown_source"], json!(true));
    assert_eq!(place["retired"], json!([]));
    assert_eq!(place["taken"], json!([]));
    assert_eq!(place["already_here"], json!([]));
    assert_eq!(place["comes_back"], json!([]));
    assert_eq!(
        rig.stream.info().await.unwrap().state.last_sequence,
        sequence
    );
}
