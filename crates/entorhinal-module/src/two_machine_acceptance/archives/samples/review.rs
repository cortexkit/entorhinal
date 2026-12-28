use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    fake_door::Effect,
    fake_participant::{Effect as ParticipantEffect, FakeParticipant},
    log_client::TransportError,
};
use cortexkit_role_agent_data::describe::{Formats, PREPARE_RECEIVER_READS};

const FLOOR: &str = "test/v1+floor";

fn archive_formats(reads: &[&str]) -> Formats {
    Formats::new(
        [("agent".into(), "test/v1".into())].into(),
        reads.iter().map(|format| (*format).into()).collect(),
    )
}

fn prepared_item(module: &str, session_ref: String, format: &str) -> Value {
    json!({"ref_kind":"agent","ref":AGENT,"sessionRef":session_ref,
        "stream":format!("reserved:{module}"),"endOffset":42,"digest":"a".repeat(64),
        "format":format,"frozen":true})
}

enum ChangeDuringConfirmation {
    Reads(Arc<FakeParticipant>),
    Feature(Arc<FakeParticipant>),
}

#[async_trait]
impl OperatorConfirmer for ChangeDuringConfirmation {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        match self {
            Self::Reads(participant) => participant.set_formats(archive_formats(&[FLOOR])),
            Self::Feature(participant) => participant.set_features(&[PREPARE_RECEIVER_READS]),
        }
        Ok(())
    }
}

#[tokio::test]
async fn archive_review_refuses_read_or_feature_changes_during_confirmation() {
    let world = World::new().await;
    let mut a = world.machine(A, &["entorhinal", "runner"]);
    claim_ready(&a, "held_here").await;
    let runner = a.participants["runner"].clone();
    runner.set_formats(archive_formats(&["test/v1"]));
    for (key, change) in [
        (
            "reads-changed",
            ChangeDuringConfirmation::Reads(runner.clone()),
        ),
        (
            "feature-changed",
            ChangeDuringConfirmation::Feature(runner.clone()),
        ),
    ] {
        a.machine.handler.operator_confirmer = Arc::new(change);
        refuse(
            &mut Records::default(),
            &a,
            DIRECT,
            ARCHIVE,
            archive_request(key),
            "operator_approval_stale",
        )
        .await;
    }
    assert!(!runner
        .wire_calls()
        .iter()
        .any(|(op, _)| op == "agent_data.prepare"));
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_retries_startup_claim_when_membership_catches_up() {
    drive(Box::pin(async {
        let world = World::new().await;
        let (log_head, resume_log) = world.broker.log_head.hold(A);
        let (residence, resume_residence) = world.broker.residence_delivery.hold(A);
        let (caught_up, resume_caught_up) = world.broker.caught_up_delivery.hold(A);
        let a = world.machine(A, SOURCE);

        hang_guard("two deferred seed verifications", async {
            // Hold the log tail's head read before the KV verifier can read
            // the same head to discover the startup claim writer's key.
            log_head.await.unwrap();
            residence.await.unwrap();
            let mut changes = a.machine.handler.move_wake.subscribe();
            let initial = changes.hub_generation();
            resume_residence.send(()).unwrap();
            caught_up.await.unwrap();

            // With CaughtUp still held, only claim verification wakes us:
            // once for the delivery and once for the interval's immediate retry.
            while changes.hub_generation() < initial + 2 {
                changes.notified().await;
            }
            resume_caught_up.send(()).unwrap();
            a.progress
                .clone()
                .wait_for(|seen| *seen == Some(world.broker.head()))
                .await
                .unwrap();
            assert!(!a.hub.ready());
            let claim = read_claim(&a);
            assert_eq!(claim["status"], "unclaimed");
            assert_eq!(claim["stale"], true);
        })
        .await;

        // No more KV deliveries or retry ticks. Membership's commit must trigger
        // verification so agent.where reports the startup claim as held_here and fresh.
        resume_log.send(()).unwrap();
        hang_guard("membership readiness", a.residence_caught_up()).await;
        claim_ready(&a, "held_here").await;
        ArchiveMachine::close_all([a]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_seals_format_even_without_a_published_node() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
        claim_ready(&a, "held_here").await;
        assert!(a.watched_node(A).await.is_none());

        let archive = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("without-node"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&archive, MoveStep::Done).await;
        claim_ready(&b, "archived").await;
        let cut = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&archive, "same-runner-format"),
            "22222222222222222222222222222222",
        )
        .await;

        // Both runners advertise and use test/v1. A lagging hub advertisement
        // must not make their otherwise compatible file unreadable.
        b.drive_to(&cut, MoveStep::Done).await;
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_refuses_unconfirmed_prepared_formats_before_seal() {
    drive(Box::pin(async {
        for module in ["runner", "undeclared"] {
            let world = World::new().await;
            let a = world.machine(A, &["entorhinal", module]);
            claim_ready(&a, "held_here").await;
            if module == "runner" {
                a.participants[module].set_prepare(
                    serde_json::from_value(json!({
                        "items":[{"ref_kind":"agent","ref":AGENT,"sessionRef":"11".repeat(16),
                        "stream":"reserved:runner","endOffset":42,"digest":"a".repeat(64),
                        "format":"different/v2","frozen":true}],"external":[]
                    }))
                    .unwrap(),
                );
            } else {
                a.participants[module]
                    .set_formats(Formats::new(Default::default(), vec!["test/v1".into()]));
            }
            let cut = admit(
                &mut Records::default(),
                &a,
                RELAY,
                ARCHIVE,
                archive_request("unconfirmed-format"),
                "11111111111111111111111111111111",
            )
            .await;
            a.drive_to(&cut, MoveStep::Aborted).await;
            let row = a.row(&cut);
            assert_eq!(row.reason.as_deref(), Some("archive_format_unconfirmed"));
            assert_eq!(
                row.detail,
                Some(json!({"module_id":module,"ref_kind":"agent"}))
            );
            assert!(row.claim_take_body.is_none());
            assert!(a.participants[module].frozen().is_empty());
            assert!(a.door.archive(&cut).is_none());
            ArchiveMachine::close_all([a]).await;
        }
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_refuses_mixed_prepared_formats_for_one_kind() {
    drive(async {
        let world = World::new().await;
        let a = world.machine(A, &["entorhinal", "runner"]);
        claim_ready(&a, "held_here").await;
        a.participants["runner"].set_formats(archive_formats(&["test/v1", FLOOR]));
        a.participants["runner"].set_prepare(
            serde_json::from_value(json!({"items":[
            prepared_item("runner", "11".repeat(16), "test/v1"),
            prepared_item("runner", "22".repeat(16), FLOOR)
        ],"external":[]}))
            .unwrap(),
        );
        let cut = admit(
            &mut Records::default(),
            &a,
            RELAY,
            ARCHIVE,
            archive_request("mixed-formats"),
            "mixed",
        )
        .await;
        a.drive_to(&cut, MoveStep::Aborted).await;
        let row = a.row(&cut);
        assert_eq!(row.reason.as_deref(), Some("archive_format_unconfirmed"));
        assert_eq!(
            row.detail,
            Some(json!({"module_id":"runner","ref_kind":"agent"}))
        );
        assert!(a.door.archive(&cut).is_none());
        ArchiveMachine::close_all([a]).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_seals_prepared_formats_and_restore_checks_them_before_import() {
    drive(async {
        let world = World::new().await;
        let modules = &["broca", "entorhinal", "mc"];
        let a = world.machine(A, modules);
        let b = world.machine(B, modules);
        claim_ready(&a, "held_here").await;
        for (index, module) in [(0, "broca"), (2, "mc")] {
            a.participants[module].set_formats(archive_formats(&[FLOOR]));
            b.participants[module].set_formats(archive_formats(&["test/v1"]));
            let item = prepared_item(module, format!("{:032x}", index + 16), FLOOR);
            a.participants[module].set_prepare(
                serde_json::from_value(json!({"items":[item],"external":[]})).unwrap(),
            );
        }
        a.participants["broca"].set_features(&[PREPARE_RECEIVER_READS]);
        a.participants["mc"].script(
            "agent_data.prepare",
            ParticipantEffect::LoseReply(TransportError::NoReply),
        );
        a.participants["mc"].script(
            "agent_data.status",
            ParticipantEffect::FailBefore(TransportError::NoReply),
        );
        let mut records = Records::default();
        let cut = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("prepared-format"),
            "prepared",
        )
        .await;
        a.tick(&cut).await;
        let row = a.row(&cut);
        let plan_ref = plan_session_ref(AGENT, &cut);
        assert_eq!(row.step, MoveStep::Preparing);
        assert_eq!(row.plan["_source"]["pending"]["module_id"], "mc");
        assert_eq!(row.plan["formats"]["broca"]["agent"], FLOOR);
        assert_eq!(row.plan["archive_writes"]["broca"]["agent"], "test/v1");
        assert!(
            !a.door
                .session_calls()
                .iter()
                .any(|(op, p)| { op == "session.admit" && p["sessionRef"] == plan_ref }),
            "entorhinal must not seal its plan before mc answers prepare"
        );

        a.drive_to(&cut, MoveStep::Done).await;
        let sent = a
            .door
            .session_calls()
            .into_iter()
            .find_map(|(op, p)| (op == "session.admit" && p["sessionRef"] == plan_ref).then_some(p))
            .unwrap();
        let sealed: crate::session_move::restore_plan::RestorePlan = serde_json::from_slice(
            &crate::session_move::unhex(sent["bytes"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            sealed
                .participants
                .iter()
                .map(|p| p.module.as_str())
                .collect::<Vec<_>>(),
            *modules
        );
        let label = a.door.archive(&cut).unwrap().archive.label;
        for module in ["broca", "mc"] {
            let participant = sealed
                .participants
                .iter()
                .find(|p| p.module == module)
                .unwrap();
            assert_eq!(participant.formats.as_ref().unwrap()["agent"], FLOOR);
            let label_entry = label
                .participants
                .iter()
                .find(|p| p.module == module)
                .unwrap();
            assert_eq!(label_entry.format, FLOOR);
            assert_eq!(
                a.row(&cut).plan["archive_writes"][module]["agent"],
                "test/v1"
            );
            let calls = a.participants[module].wire_calls();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(op, _)| op == "agent_data.prepare")
                    .count(),
                2
            );
            for (op, params) in calls {
                if op == "agent_data.prepare" && module == "broca" {
                    assert_eq!(params.get("receiver_reads"), Some(&json!([FLOOR])));
                } else {
                    assert!(params.get("receiver_reads").is_none(), "{module} {op}");
                }
            }
        }

        claim_ready(&b, "archived").await;
        let refused = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&cut, "only-original-format"),
            "refused",
        )
        .await;
        b.drive_to(&refused, MoveStep::Aborted).await;
        assert_eq!(
            b.row(&refused).reason.as_deref(),
            Some("restore_runner_missing")
        );
        for module in ["broca", "mc"] {
            assert!(!b.participants[module]
                .wire_calls()
                .iter()
                .any(|(op, _)| op == "agent_data.import"));
            b.participants[module].set_formats(archive_formats(&[FLOOR]));
        }
        let restored = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&cut, "prepared-format-supported"),
            "restored",
        )
        .await;
        b.drive_to(&restored, MoveStep::Done).await;
        claim_ready(&b, "held_here").await;
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_does_not_store_a_ticket_echoed_in_a_seal_refusal() {
    let message = format!("echoed ticket: {TICKET}");
    let (cut, refusals) = RefusalLog::capture(drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        claim_ready(&a, "held_here").await;
        let cut = admit(
            &mut Records::default(),
            &a,
            RELAY,
            ARCHIVE,
            archive_request("seal-refusal"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&cut, MoveStep::Exported).await;
        a.door.script(
            "cut.seal",
            Effect::FailBefore(TransportError::Refusal {
                code: "archive_ticket_unknown".into(),
                detail: Some(json!({"input": TICKET})),
                message: Some(message.clone()),
            }),
        );
        a.tick(&cut).await;
        assert_no_ticket(&a, &cut);
        assert_eq!(
            a.row(&cut).abort_requested.unwrap()["reason"],
            "archive_ticket_unknown"
        );
        a.drive_to(&cut, MoveStep::Aborted).await;
        let reply = call(
            &mut Records::default(),
            &a,
            DIRECT,
            ARCHIVE_STATUS,
            json!({"cut_id":cut}),
        )
        .await;
        assert_eq!(reply["result"]["state"]["code"], "archive_ticket_unknown");
        assert!(!reply.to_string().contains(TICKET));
        assert_no_ticket(&a, &cut);
        ArchiveMachine::close_all([a]).await;
        cut
    })))
    .await;
    let seal =
        format!("cut={cut:?};peer=\"engram\";op=\"cut.seal\";code=\"archive_ticket_unknown\";");
    assert!(
        refusals.iter().any(|line| line.starts_with(&seal)),
        "seal refusal warning was not logged with its reason code"
    );
    assert!(
        refusals.iter().all(|line| !line.contains(TICKET)),
        "refused seal logged the file ticket"
    );
}

#[tokio::test(start_paused = true)]
async fn archive_review_redacts_takeover_refusal_but_keeps_known_reason() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let log = trace.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || Trace(log.clone()))
        .finish();
    let _capture = tracing::subscriber::set_default(subscriber);
    tracing::info!("archive restore refusal capture started");
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
        claim_ready(&a, "held_here").await;
        let archive = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("before-takeover-refusal"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&archive, MoveStep::Done).await;
        claim_ready(&b, "archived").await;
        let cut = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&archive, "refused-takeover"),
            "22222222222222222222222222222222",
        )
        .await;
        b.door.script(
            "cut.takeover",
            Effect::FailBefore(TransportError::Refusal {
                code: "archive_unreadable".into(),
                detail: Some(json!({"reason":"damaged", "input":TICKET})),
                message: Some(format!("echoed ticket: {TICKET}")),
            }),
        );
        b.tick(&cut).await;
        assert_no_ticket(&b, &cut);
        assert_eq!(
            b.row(&cut).abort_requested.unwrap()["detail"],
            json!({"reason":"damaged"})
        );
        b.drive_to(&cut, MoveStep::Aborted).await;
        let reply = call(
            &mut records,
            &b,
            DIRECT,
            RESTORE_STATUS,
            json!({"cut_id":cut}),
        )
        .await;
        assert_eq!(reply["result"]["state"]["code"], "archive_unreadable");
        assert_eq!(
            reply["result"]["state"]["detail"],
            json!({"reason":"damaged"})
        );
        assert!(!reply.to_string().contains(TICKET));
        assert_no_ticket(&b, &cut);
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
    let log = trace.lock().unwrap();
    let log = String::from_utf8_lossy(&log);
    assert!(log.contains("archive restore refusal capture started"));
    assert!(
        !log.contains(TICKET),
        "refused takeover logged the file ticket"
    );
}

#[tokio::test(start_paused = true)]
async fn archive_seal_unavailable_thaws_participants_and_allows_a_fresh_request() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        claim_ready(&a, "held_here").await;
        let mut records = Records::default();
        let request = |key| json!({"agent_id":AGENT,"request_key":key});
        let cut = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            request("seal-outage"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&cut, MoveStep::Exported).await;
        assert!(a
            .participants
            .values()
            .any(|peer| !peer.frozen().is_empty()));

        a.door.script(
            "cut.seal",
            Effect::ArchiveRefuse("unavailable".into(), None),
        );
        a.drive_to(&cut, MoveStep::Aborted).await;
        assert_eq!(
            status(&mut records, &a, ARCHIVE_STATUS, &cut, "failed").await,
            json!({"kind":"failed","step":"sealing","code":"unavailable"})
        );
        assert!(a.participants.values().all(|peer| peer.frozen().is_empty()));
        assert!(a.door.cut(&cut).is_none() && a.door.archive(&cut).is_none());
        let calls = a.door.calls();
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.request.cut_id() == cut)
                .map(|call| call.request.op())
                .collect::<Vec<_>>(),
            ["cut.seal"]
        );
        claim_ready(&a, "held_here").await;

        let retry = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            request("seal-outage-retry"),
            "22222222222222222222222222222222",
        )
        .await;
        assert_ne!(retry, cut);
        a.drive_to(&retry, MoveStep::Done).await;
        ArchiveMachine::close_all([a]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_retries_unavailable_status_after_seal() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        claim_ready(&a, "held_here").await;
        let cut = admit(
            &mut Records::default(),
            &a,
            RELAY,
            ARCHIVE,
            archive_request("status-outage"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&cut, MoveStep::Sealed).await;
        assert!(a.row(&cut).protection_ticket.is_none());
        for code in [
            "unavailable",
            "handoff_not_covered",
            "cut_store_full",
            "hub_unavailable",
        ] {
            a.door
                .script("cut.status", Effect::ArchiveRefuse(code.into(), None));
            a.tick(&cut).await;
            let checkpoint = a.row(&cut);
            assert_eq!(checkpoint.step, MoveStep::Sealed);
            assert!(
                checkpoint.abort_requested.is_none(),
                "transient cut.status refusal requested abort: {:?}",
                checkpoint.abort_requested
            );
            assert_eq!(
                checkpoint.hold,
                Some(json!({"op":"cut.status","code":code}))
            );
        }
        a.drive_to(&cut, MoveStep::Done).await;
        ArchiveMachine::close_all([a]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_malformed_status_holds_and_cancel_cleans_up() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let mut records = Records::default();
        claim_ready(&a, "held_here").await;
        let cut = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("malformed-status"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&cut, MoveStep::Sealed).await;
        a.door
            .script("cut.status", Effect::Reply(json!({"state":"unexpected"})));
        a.tick(&cut).await;
        assert!(a.row(&cut).abort_requested.is_none());
        let writing = status(&mut records, &a, ARCHIVE_STATUS, &cut, "writing").await;
        assert_eq!(
            writing["hold"],
            json!({"op":"cut.status","code":"door_protocol"})
        );

        let reply = call(
            &mut records,
            &a,
            DIRECT,
            ARCHIVE_CANCEL,
            json!({"cut_id":cut,"request_key":"cancel-malformed"}),
        )
        .await;
        assert_eq!(reply["result"]["state"]["kind"], "cancelling");
        a.drive_to(&cut, MoveStep::Aborted).await;
        assert_eq!(a.row(&cut).reason.as_deref(), Some("cancelled"));
        assert!(a.participants["runner"].frozen().is_empty());
        assert_eq!(
            a.door.archive(&cut).unwrap().outcome,
            Some(crate::door_client::ReleaseOutcome::Aborted)
        );
        ArchiveMachine::close_all([a]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_definitive_status_results_abort_the_save() {
    use crate::door_client::{ArchiveProgress, ArchiveWriteState};
    drive(Box::pin(async {
        for (code, effect) in [
            (
                "unavailable",
                Effect::ArchiveWrite(ArchiveProgress {
                    state: ArchiveWriteState::Failed,
                    code: Some("unavailable".into()),
                    detail: None,
                    message: None,
                }),
            ),
            ("not_found", Effect::ArchiveRefuse("not_found".into(), None)),
        ] {
            let world = World::new().await;
            let a = world.machine(A, SOURCE);
            claim_ready(&a, "held_here").await;
            let cut = admit(
                &mut Records::default(),
                &a,
                RELAY,
                ARCHIVE,
                archive_request("definitive-status"),
                "11111111111111111111111111111111",
            )
            .await;
            a.drive_to(&cut, MoveStep::Sealed).await;
            a.door.script("cut.status", effect);
            a.drive_to(&cut, MoveStep::Aborted).await;
            assert_eq!(a.row(&cut).reason.as_deref(), Some(code));
            ArchiveMachine::close_all([a]).await;
        }
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_cleans_up_after_a_pending_import_is_refused() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
        claim_ready(&a, "held_here").await;
        a.publish_node().await;
        let archive = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("before-import"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&archive, MoveStep::Done).await;
        claim_ready(&b, "archived").await;
        let cut = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&archive, "recover-import"),
            "22222222222222222222222222222222",
        )
        .await;
        let runner = &b.participants["runner"];
        for _ in 0..2 {
            runner.script(
                "agent_data.import",
                ParticipantEffect::FailBefore(TransportError::NoReply),
            );
        }
        for _ in 0..3 {
            b.tick(&cut).await;
        }
        assert_eq!(
            b.row(&cut).plan["_receiver"]["pending"]["op"],
            "agent_data.import"
        );

        // The restarted receiver gets a definitive refusal to stage this cut.
        // Preserving the pending intent must not force cleanup to keep importing.
        for _ in 0..4 {
            runner.script(
                "agent_data.import",
                ParticipantEffect::FailBefore(TransportError::Refusal {
                    code: "local_advanced".into(),
                    detail: None,
                    message: None,
                }),
            );
        }
        b.tick(&cut).await;
        assert_eq!(
            b.row(&cut).abort_requested.unwrap()["reason"],
            "local_advanced"
        );
        for _ in 0..3 {
            b.tick(&cut).await;
        }
        assert_eq!(
            b.row(&cut).step,
            MoveStep::Aborted,
            "restore did not finish cleanup after a terminal import refusal"
        );
        assert!(runner.staged().is_empty());
        assert_eq!(
            b.door.restore(&cut).unwrap().phase,
            crate::fake_door::RestorePhase::Aborted
        );
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn archive_review_targets_require_the_archived_ref_kind() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
        claim_ready(&a, "held_here").await;
        a.publish_node().await;
        b.advertise_node(vec![
            Participant {
                module: "entorhinal".into(),
                ref_kinds: vec!["session-bindings".into()],
                optional: false,
                formats: Some(crate::hub_moves::Formats {
                    reads: vec!["session-bindings/v2".into()],
                    writes: [("session-bindings".into(), "session-bindings/v2".into())].into(),
                }),
            },
            Participant {
                module: "runner".into(),
                ref_kinds: vec!["session".into()],
                optional: false,
                formats: Some(crate::hub_moves::Formats {
                    reads: vec!["test/v1".into()],
                    writes: [("session".into(), "test/v1".into())].into(),
                }),
            },
        ])
        .await;
        let cut = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("required-agent-ref"),
            "11111111111111111111111111111111",
        )
        .await;
        a.drive_to(&cut, MoveStep::Done).await;
        claim_ready(&a, "archived").await;
        let reply = call(&mut records, &a, DIRECT, TARGETS, json!({"agent_id":AGENT})).await;
        let target = reply["result"]["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|target| target["box"] == B)
            .unwrap();
        assert_eq!(
            target["can_take"].as_bool(),
            Some(false),
            "the target runner doesn't declare the archived agent ref kind: {target}"
        );
        assert_eq!(
            target["reasons"],
            json!([
                {"kind":"different_runner","module":"optional"},
                {"kind":"missing_ref_kind","module":"runner","ref_kind":"agent"}
            ])
        );
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}
