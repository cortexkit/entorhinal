use super::*;

pub(super) async fn run() -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, &["optional", "prefrontal"]);
    let b = world.machine(B, &["optional", "prefrontal"]);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-participant-refusal").await;

    for _ in 0..2 {
        a.participants["optional"].script(
            "agent_data.prepare",
            Effect::Refuse(Refusal {
                code: "unavailable".into(),
                message: Some("lease_acquiring".into()),
                detail: None,
            }),
        );
        a.tick(&cut).await;
    }
    let held = status(
        &mut records,
        "status-lease-acquiring",
        &a,
        &cut,
        MoveStep::Preparing,
    )
    .await;
    assert_eq!(held["hold"]["code"], "unavailable");
    assert_eq!(held["hold"]["message"], "lease_acquiring");
    assert_eq!(held["hold"]["module_id"], "optional");
    assert_eq!(held["hold"]["op"], "agent_data.prepare");

    let message = format!("Agent {AGENT} can't move: no_runner_head_binding.");
    a.participants["prefrontal"].script(
        "agent_data.prepare",
        Effect::Refuse(Refusal {
            code: "not_exportable".into(),
            message: Some(message.clone()),
            detail: None,
        }),
    );
    a.drive_to(&cut, MoveStep::Aborted).await;
    let aborted = status(
        &mut records,
        "status-participant-refused",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(aborted["reason"], "participant_refused");
    assert_eq!(aborted["hold"], Value::Null);
    assert_eq!(aborted["seal_sent"], false);
    assert_eq!(aborted["side"], "source");
    assert_eq!(
        aborted["detail"],
        json!({
            "code":"not_exportable", "contract_violation":false, "detail":null,
            "message":message, "module_id":"prefrontal", "op":"agent_data.prepare"
        })
    );
    listed(&mut records, "moves-participant-refused", &a, &aborted).await;

    let cut = start(&mut records, &a, "move-for-operator-abort").await;
    let accepted = abort(&mut records, "operator-abort", &a, &cut).await;
    assert_eq!(accepted["result"]["abort_requested"]["reason"], "operator");
    a.drive_to(&cut, MoveStep::Aborted).await;
    let operator_aborted = status(
        &mut records,
        "status-operator-aborted",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(operator_aborted["reason"], "operator");
    assert_eq!(operator_aborted["detail"], Value::Null);
    assert_eq!(operator_aborted["hold"], Value::Null);
    assert_eq!(operator_aborted["seal_sent"], false);
    listed(
        &mut records,
        "moves-operator-aborted",
        &a,
        &operator_aborted,
    )
    .await;
    ArchiveMachine::close_all([a, b]).await;
    records
}
