use super::*;
use crate::{
    fake_door::Effect, fake_participant::Effect as ParticipantEffect, log_client::TransportError,
};

#[tokio::test(start_paused = true)]
#[ignore = "review: AR-02"]
async fn archive_review_seals_format_even_without_a_published_node() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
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
        current_claim(&b, "archived").await;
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
        for _ in 0..4 {
            b.tick(&cut).await;
        }
        let result = b.row(&cut);
        assert!(
            result.reason.is_none() && result.abort_requested.is_none(),
            "same-format restore refused: {:?} {:?}",
            result.reason,
            result.abort_requested
        );
    }))
    .await;
}

#[tokio::test(start_paused = true)]
#[ignore = "review: AR-03"]
async fn archive_review_does_not_store_a_ticket_echoed_in_a_seal_refusal() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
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
            Effect::ArchiveRefuse(
                "archive_ticket_unknown".into(),
                Some(json!({"input": TICKET})),
            ),
        );
        a.tick(&cut).await;
        let checkpoint = a.row(&cut);
        assert!(checkpoint.protection_ticket.is_none());
        assert!(checkpoint.abort_requested.is_some());
        assert!(
            !serde_json::to_string(&checkpoint).unwrap().contains(TICKET),
            "the refused seal copied the ticket into the stored diagnostic"
        );
    }))
    .await;
}

#[tokio::test(start_paused = true)]
#[ignore = "review: AR-04"]
async fn archive_review_retries_unavailable_status_after_seal() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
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
        a.door.script(
            "cut.status",
            Effect::ArchiveRefuse("unavailable".into(), None),
        );
        a.tick(&cut).await;
        let checkpoint = a.row(&cut);
        assert_eq!(checkpoint.step, MoveStep::Sealed);
        assert!(
            checkpoint.abort_requested.is_none(),
            "transient cut.status refusal requested abort: {:?}",
            checkpoint.abort_requested
        );
        a.drive_to(&cut, MoveStep::Done).await;
    }))
    .await;
}

#[tokio::test(start_paused = true)]
#[ignore = "review: AR-01"]
async fn archive_review_cleans_up_after_a_pending_import_is_refused() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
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
    }))
    .await;
}

#[tokio::test(start_paused = true)]
#[ignore = "review: AR-06"]
async fn archive_review_targets_require_the_archived_ref_kind() {
    drive(Box::pin(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        let mut records = Records::default();
        a.publish_node().await;
        b.advertise_node(vec![
            Participant {
                module: "entorhinal".into(),
                ref_kinds: vec!["session-bindings".into()],
                optional: false,
                formats: None,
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
    }))
    .await;
}
