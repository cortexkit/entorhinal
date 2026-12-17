//! A participant that reads only whole streams refuses `floor_unsupported`
//! for a stream trimmed before the move. On `diverged` (agent-data 0.5.1)
//! as on `import`, that refusal aborts the move at once, without a retry.

use super::*;
use crate::move_receiver::poll_hub;

async fn refused_on(op: &'static str) {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "floor-unsupported").await;
    a.drive_to(&cut, MoveStep::Published).await;
    b.read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.participants["runner"].script(
        op,
        Effect::Refuse(Refusal {
            code: "floor_unsupported".into(),
            message: Some("this module reads whole streams".into()),
            detail: None,
        }),
    );
    b.drive_to(&cut, MoveStep::Aborted).await;
    let row = b.row(&cut);
    assert_eq!(row.reason.as_deref(), Some("participant_refused"), "{op}");
    let detail = row.detail.unwrap();
    assert_eq!(detail["code"], "floor_unsupported", "{op}");
    assert_eq!(detail["op"], op, "{op}");
    assert_eq!(detail["module_id"], "runner", "{op}");
    // The refusal was final: the participant was asked once.
    let asked = b.participants["runner"]
        .wire_calls()
        .iter()
        .filter(|(method, _)| method == op)
        .count();
    assert_eq!(asked, 1, "{op}");
    let shared = b
        .read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shared.body.state, hub_moves::State::Aborted, "{op}");
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test(start_paused = true)]
async fn floor_unsupported_on_diverged_aborts_without_retry() {
    drive(Box::pin(refused_on("agent_data.diverged"))).await;
}

#[tokio::test(start_paused = true)]
async fn floor_unsupported_on_import_aborts_without_retry() {
    drive(Box::pin(refused_on("agent_data.import"))).await;
}
