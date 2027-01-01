use super::*;
use crate::{
    fake_daemon::DaemonSnapshot, fake_door::Effect as DoorEffect, log_client::TransportError,
    participant_discovery::ParticipantDiscovery,
};

pub(super) async fn advertise(machine: &ArchiveMachine, provides: &[&str]) {
    let supervisor = machine.daemon.supervisor_list().await.unwrap();
    let mut catalog = machine.daemon.catalog_list().await.unwrap();
    catalog.modules.retain(|entry| entry.module_id != "engram");
    catalog.modules.push(
        serde_json::from_value(json!({
            "module_id":"engram","ready":true,"roles":[],"control_ops":[],
            "capabilities":{"provides":provides,"requires":[]}
        }))
        .unwrap(),
    );
    machine.daemon.restart(DaemonSnapshot {
        supervisor,
        catalog,
    });
}

async fn run(feature: bool, code: &str) -> Vec<u8> {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    claim_ready(&a, "held_here").await;
    a.publish_node().await;
    if feature {
        advertise(&a, &["engram-cut-owner/v1"]).await;
    }
    let mut records = Records::default();
    let cut = admit(
        &mut records,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("archive-kept-copy"),
        "11111111111111111111111111111111",
    )
    .await;
    a.drive_to(&cut, MoveStep::Releasing).await;
    a.door
        .script("cut.release", DoorEffect::ArchiveRefuse(code.into(), None));
    if feature && code == "cut_digest_mismatch" {
        let watch = Watch::start(&a, ARCHIVE_WATCH, &cut, "releasing").await;
        a.door.script(
            "cut.release",
            DoorEffect::LoseReply(TransportError::NoReply),
        );
        a.tick(&cut).await;
        assert_eq!(a.row(&cut).step, MoveStep::Releasing);
        a.drive_to(&cut, MoveStep::Done).await;
        let reply = call(
            &mut records,
            &a,
            DIRECT,
            ARCHIVE_STATUS,
            json!({"cut_id":cut}),
        )
        .await;
        assert_eq!(reply["result"]["state"]["kind"], "done");
        assert_eq!(reply["result"]["kept_chat_copy"]["message"], "Archive me is archived. Computer A kept its own copy of the chats, because it had changed.");
        watch
            .finish(&mut records, &a, ARCHIVE_WATCH, &cut, "done")
            .await;
    } else {
        a.door
            .script("cut.release", DoorEffect::ArchiveRefuse(code.into(), None));
        a.tick(&cut).await;
        a.tick(&cut).await;
        assert_eq!(a.row(&cut).step, MoveStep::Releasing);
        let reply = call(
            &mut records,
            &a,
            DIRECT,
            ARCHIVE_STATUS,
            json!({"cut_id":cut}),
        )
        .await;
        assert!(reply["result"].get("kept_chat_copy").is_none());
    }
    claim_ready(&a, "archived").await;
    assert!(a.door.archive(&cut).is_some());
    let mut releases = Vec::new();
    for call in a
        .door
        .calls()
        .into_iter()
        .filter(|call| call.request.cut_id() == cut)
    {
        match call.request {
            DoorRequest::Abort(_) => panic!("archive abort would delete the archive"),
            DoorRequest::Release(request) => releases.push(request.keep_copy),
            _ => {}
        }
    }
    let expected = if feature && code == "cut_digest_mismatch" {
        vec![false, true, true]
    } else {
        vec![false, false]
    };
    assert_eq!(releases, expected);
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

pub(super) async fn record() -> Vec<u8> {
    Box::pin(run(true, "cut_digest_mismatch")).await
}

#[tokio::test]
async fn keep_copy_archive_refusal_requires_the_feature_and_never_aborts() {
    Box::pin(run(true, "cut_digest_mismatch")).await;
    Box::pin(run(false, "cut_digest_mismatch")).await;
    Box::pin(run(true, "cut_stream_unknown")).await;
}
