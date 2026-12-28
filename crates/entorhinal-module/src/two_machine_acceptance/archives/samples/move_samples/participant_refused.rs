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

pub(super) async fn run_import_participant_failed() -> MoveRecords {
    use crate::move_receiver::poll_hub;
    const MESSAGE: &str = "Word Guard isn't installed on the computer that this Fonso should go to. This Fonso's messages go through it. Install it there, then try again. The Fonso stays as it was.";
    let world = World::new().await;
    let a = world.machine(A, &["prefrontal"]);
    let b = world.machine(B, &["prefrontal"]);
    ready(&a, &b).await;
    b.participants["prefrontal"].script(
        "agent_data.import",
        Effect::Refuse(Refusal {
            code: "participant_failed".into(),
            message: Some(MESSAGE.into()),
            detail: Some(json!({"reason":"move_provider_missing:word-guard"})),
        }),
    );

    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-import-participant-failed").await;
    a.drive_to(&cut, MoveStep::Published).await;
    let detail = json!({
        "code":"participant_failed",
        "detail":{"reason":"move_provider_missing:word-guard"},
        "message":MESSAGE,
        "module_id":"prefrontal",
        "op":"agent_data.import",
    });

    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Aborted).await;
    let receiver = status(
        &mut records,
        "receiver-status-participant-failed",
        &b,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(receiver["reason"], "participant_refused");
    assert_eq!(receiver["detail"], detail);
    assert_eq!(receiver["hold"], Value::Null);
    assert_eq!(receiver["side"], "receiver");
    listed(
        &mut records,
        "receiver-moves-participant-failed",
        &b,
        &receiver,
    )
    .await;

    progress::watched_move(&a, &cut, hub_moves::State::Aborted).await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let source = status(
        &mut records,
        "source-status-participant-failed",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(source["reason"], "participant_refused");
    assert_eq!(source["detail"], detail);
    assert_eq!(source["hold"], Value::Null);
    assert_eq!(source["side"], "source");
    listed(&mut records, "source-moves-participant-failed", &a, &source).await;
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn run_import_participant_failed_causes() -> MoveRecords {
    use crate::move_receiver::poll_hub;
    const MESSAGE: &str = "Word Guard isn't installed on the computer that this Fonso should go to. This Fonso's messages go through it. Install it there, then try again. The Fonso stays as it was.";
    let participant_detail = json!({
        "reason": "move_provider_missing:word-guard",
        "causes": [
            {
                "code": "move_part_missing",
                "group": "settings",
                "values": {
                    "module": {
                        "id": "word-guard",
                        "name": "Word Guard"
                    },
                    "problem": "not_installed"
                }
            }
        ]
    });
    let world = World::new().await;
    let a = world.machine(A, &["prefrontal"]);
    let b = world.machine(B, &["prefrontal"]);
    ready(&a, &b).await;
    b.participants["prefrontal"].script(
        "agent_data.import",
        Effect::Refuse(Refusal {
            code: "participant_failed".into(),
            message: Some(MESSAGE.into()),
            detail: Some(participant_detail.clone()),
        }),
    );

    let mut records = MoveRecords::default();
    let cut = start(
        &mut records,
        &a,
        "move-for-import-participant-failed-causes",
    )
    .await;
    a.drive_to(&cut, MoveStep::Published).await;
    let detail = json!({
        "code": "participant_failed",
        "detail": participant_detail,
        "message": MESSAGE,
        "module_id": "prefrontal",
        "op": "agent_data.import",
    });

    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Aborted).await;
    let receiver = status(
        &mut records,
        "receiver-status-participant-failed-causes",
        &b,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(receiver["reason"], "participant_refused");
    assert_eq!(receiver["detail"], detail);
    assert_eq!(receiver["hold"], Value::Null);
    assert_eq!(receiver["side"], "receiver");
    listed(
        &mut records,
        "receiver-moves-participant-failed-causes",
        &b,
        &receiver,
    )
    .await;

    progress::watched_move(&a, &cut, hub_moves::State::Aborted).await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let source = status(
        &mut records,
        "source-status-participant-failed-causes",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(source["reason"], "participant_refused");
    assert_eq!(source["detail"], detail);
    assert_eq!(source["hold"], Value::Null);
    assert_eq!(source["side"], "source");
    listed(
        &mut records,
        "source-moves-participant-failed-causes",
        &a,
        &source,
    )
    .await;
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn run_import_participant_failed_truncated() -> MoveRecords {
    use crate::move_receiver::poll_hub;
    // Construct a realistic multi-cause refusal whose serialized move detail
    // exceeds the 2048-byte hub DETAIL_CAP, so bounded_detail drops the nested
    // detail object (and message) whole rather than cutting JSON mid-object.
    let causes: Vec<Value> = (1..=20)
        .map(|i| {
            let id = format!("missing-plugin-{i:02}");
            let name = format!("Missing Plugin {i:02}");
            json!({
                "code": "move_part_missing",
                "group": "settings",
                "values": {
                    "module": {"id": id, "name": name},
                    "problem": "not_installed"
                }
            })
        })
        .collect();
    let message = "Several plugins aren't installed on the computer that this Fonso should go to. Install them there, then try again. The Fonso stays as it was.";
    let participant_detail = json!({
        "reason": "move_provider_missing:missing-plugin-01",
        "causes": causes,
    });
    let full_detail = json!({
        "code": "participant_failed",
        "detail": participant_detail,
        "message": message,
        "module_id": "prefrontal",
        "op": "agent_data.import",
    });
    assert!(
        serde_json::to_vec(&full_detail).unwrap().len() > entorhinal_core::move_record::DETAIL_CAP,
        "fixture must exceed DETAIL_CAP so bounded_detail omits the nested detail"
    );
    let truncated_detail = json!({
        "code": "participant_failed",
        "module_id": "prefrontal",
        "op": "agent_data.import",
        "truncated": true,
    });

    let world = World::new().await;
    let a = world.machine(A, &["prefrontal"]);
    let b = world.machine(B, &["prefrontal"]);
    ready(&a, &b).await;
    b.participants["prefrontal"].script(
        "agent_data.import",
        Effect::Refuse(Refusal {
            code: "participant_failed".into(),
            message: Some(message.into()),
            detail: Some(participant_detail),
        }),
    );

    let mut records = MoveRecords::default();
    let cut = start(
        &mut records,
        &a,
        "move-for-import-participant-failed-truncated",
    )
    .await;
    a.drive_to(&cut, MoveStep::Published).await;

    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Aborted).await;
    let receiver = status(
        &mut records,
        "receiver-status-participant-failed-truncated",
        &b,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(receiver["reason"], "participant_refused");
    assert_eq!(receiver["detail"], full_detail);
    assert_eq!(receiver["hold"], Value::Null);
    assert_eq!(receiver["side"], "receiver");
    listed(
        &mut records,
        "receiver-moves-participant-failed-truncated",
        &b,
        &receiver,
    )
    .await;

    progress::watched_move(&a, &cut, hub_moves::State::Aborted).await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let source = status(
        &mut records,
        "source-status-participant-failed-truncated",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(source["reason"], "participant_refused");
    assert_eq!(source["detail"], truncated_detail);
    assert_eq!(source["hold"], Value::Null);
    assert_eq!(source["side"], "source");
    listed(
        &mut records,
        "source-moves-participant-failed-truncated",
        &a,
        &source,
    )
    .await;
    ArchiveMachine::close_all([a, b]).await;
    records
}

#[tokio::test(start_paused = true)]
async fn import_participant_failed_forwards_causes_and_drops_oversized_detail_cleanly() {
    use crate::move_receiver::poll_hub;
    use cortexkit_role_agent_data::errors::ErrorBody;

    let refusal_body = json!({
        "code": "participant_failed",
        "message": "Word Guard isn't installed on the computer that this Fonso should go to. This Fonso's messages go through it. Install it there, then try again. The Fonso stays as it was.",
        "detail": {
            "reason": "move_provider_missing:word-guard",
            "causes": [
                {
                    "code": "move_part_missing",
                    "group": "settings",
                    "values": {
                        "module": {
                            "id": "word-guard",
                            "name": "Word Guard"
                        },
                        "problem": "not_installed"
                    }
                }
            ]
        }
    });
    let parsed: ErrorBody =
        serde_json::from_value(refusal_body.clone()).expect("agent-data 0.5.5 accepts causes");
    let strict = parsed
        .participant_failed_detail()
        .expect("strict detail skips causes")
        .expect("detail present");
    assert_eq!(
        strict.reason.as_deref(),
        Some("move_provider_missing:word-guard")
    );

    let world = World::new().await;
    let a = world.machine(A, &["prefrontal"]);
    let b = world.machine(B, &["prefrontal"]);
    ready(&a, &b).await;
    b.participants["prefrontal"].script(
        "agent_data.import",
        Effect::Refuse(Refusal {
            code: refusal_body["code"].as_str().unwrap().into(),
            message: refusal_body["message"].as_str().map(str::to_owned),
            detail: Some(refusal_body["detail"].clone()),
        }),
    );

    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-import-participant-causes").await;
    a.drive_to(&cut, MoveStep::Published).await;
    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Aborted).await;
    let receiver = status(&mut records, "rx", &b, &cut, MoveStep::Aborted).await;
    assert_eq!(receiver["detail"]["detail"], refusal_body["detail"]);

    progress::watched_move(&a, &cut, hub_moves::State::Aborted).await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let source = status(&mut records, "tx", &a, &cut, MoveStep::Aborted).await;
    assert_eq!(source["detail"]["detail"], refusal_body["detail"]);

    // Oversized participant detail must drop the nested detail object cleanly
    // rather than truncating mid-JSON, preserving code, op, and module_id.
    let huge = json!({
        "code": "participant_failed",
        "module_id": "prefrontal",
        "op": "agent_data.import",
        "message": "m".repeat(2500),
        "detail": refusal_body["detail"],
    });
    let bounded = entorhinal_core::move_record::bounded_detail(&huge);
    assert_eq!(bounded["truncated"], true);
    assert_eq!(bounded["code"], "participant_failed");
    assert_eq!(bounded["module_id"], "prefrontal");
    assert_eq!(bounded["op"], "agent_data.import");
    assert!(bounded.get("detail").is_none());

    ArchiveMachine::close_all([a, b]).await;
}
