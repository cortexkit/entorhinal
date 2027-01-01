use super::*;
use crate::{fake_door::Effect as DoorEffect, log_client::TransportError};

async fn run(archive: bool, feature: bool) {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    let b = world.machine(B, SOURCE);
    ready(&a, &b).await;
    super::super::keep_copy::advertise(
        &a,
        if feature {
            &["engram-cut-owner/v1"]
        } else {
            &[]
        },
    )
    .await;
    let cut = if archive {
        let mut records = Records::default();
        admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request("seal-owner"),
            "11111111111111111111111111111111",
        )
        .await
    } else {
        start(&mut MoveRecords::default(), &a, "seal-owner").await
    };
    a.drive_to(&cut, MoveStep::Exported).await;
    let epoch = read_claim(&a)["epoch"].as_u64().unwrap();
    assert!(epoch > 0);
    a.door.script(
        "cut.seal",
        DoorEffect::FailBefore(TransportError::Unavailable),
    );
    a.door
        .script("cut.status", DoorEffect::Refuse("unavailable".into()));
    a.tick(&cut).await;
    assert_eq!(a.row(&cut).step, MoveStep::Exported);
    assert!(a.row(&cut).seal_sent);

    // Each tick starts with a new Source and a store read. An Engram upgrade
    // or downgrade between attempts must not change the already sent request.
    super::super::keep_copy::advertise(
        &a,
        if feature {
            &[]
        } else {
            &["engram-cut-owner/v1"]
        },
    )
    .await;
    a.drive_to(&cut, MoveStep::Sealed).await;
    let requests: Vec<_> = a
        .door
        .calls()
        .into_iter()
        .filter_map(|call| match call.request {
            DoorRequest::Seal(seal) if seal.cut_id == cut => Some(json!(seal)),
            _ => None,
        })
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    if feature {
        assert_eq!(requests[0]["agentId"], AGENT);
        assert_eq!(requests[0]["claimEpoch"], epoch);
    } else {
        assert!(requests[0].get("agentId").is_none());
        assert!(requests[0].get("claimEpoch").is_none());
    }
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn cut_seal_owner_is_negotiated_and_stays_fixed_on_restart() {
    for archive in [false, true] {
        for feature in [false, true] {
            Box::pin(run(archive, feature)).await;
        }
    }
}
