use super::*;
use crate::{
    move_receiver::poll_hub,
    participant_client::{AgentRef, DivergedState},
};

pub(super) async fn run(state: &str, with_reason: bool) -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, &["basal"]);
    let b = world.machine(B, &["basal"]);
    ready(&a, &b).await;
    let reference = AgentRef::new("agent", AGENT);
    let reason = "Automation 'Docs proposals' still exists here";
    let diverged = match state {
        "advanced" => DivergedState::Advanced,
        "unknown" => DivergedState::Unknown,
        _ => panic!("unsupported state {state}"),
    };
    if with_reason {
        b.participants["basal"].set_diverged_reason(reference, diverged, reason);
    } else {
        b.participants["basal"].set_diverged(reference, diverged);
    }
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-diverged").await;
    a.drive_to(&cut, MoveStep::Published).await;
    b.participants["basal"].hold(AgentRef::new("agent", AGENT));
    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Aborted).await;
    let receiver = status(
        &mut records,
        "receiver-status-diverged",
        &b,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    let mut detail = json!({"module_id":"basal", "ref":AGENT, "state":state});
    if with_reason {
        detail["reason"] = json!(reason);
    }
    assert_eq!(receiver["reason"], "diverged");
    assert_eq!(receiver["detail"], detail);
    assert_eq!(receiver["side"], "receiver");
    listed(&mut records, "receiver-moves-diverged", &b, &receiver).await;

    progress::watched_move(&a, &cut, hub_moves::State::Aborted).await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let source = status(
        &mut records,
        "source-status-diverged",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(source["reason"], "diverged");
    assert_eq!(source["detail"], detail);
    assert_eq!(source["side"], "source");
    listed(&mut records, "source-moves-diverged", &a, &source).await;
    ArchiveMachine::close_all([a, b]).await;
    records
}
