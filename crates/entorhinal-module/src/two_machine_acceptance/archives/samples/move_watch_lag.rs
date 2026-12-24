//! Each computer watches the hub on its own, so it can act before the watch
//! shows a record it just wrote. The hub also keeps only the newest revision
//! of a key: a watch that fell behind skips the replaced move records and can
//! deliver the residence handover before any newer move record.

use super::{
    move_record_gone::{ReapedMove, CUT},
    *,
};
use crate::{
    hub_moves::State, hub_residence::MovePosition, move_receiver::Receiver, move_source::Source,
};
use entorhinal_core::move_store::MoveSide;

type Resume = oneshot::Sender<()>;

/// Tick once without first waiting for this computer's watch to catch up.
async fn tick(machine: &ArchiveMachine) {
    advance_driver_clock(60_000);
    let worker = machine.worker();
    match machine.row(CUT).side {
        MoveSide::Source => Source::new(worker, CUT.into()).tick().await,
        MoveSide::Receiver => {
            let liveness = machine.machine.handler.liveness.clone();
            Receiver::new(worker, CUT.into(), liveness).tick().await
        }
    }
    .unwrap();
}

async fn assert_watch_shows(machine: &ArchiveMachine, state: State, position: MovePosition) {
    let seen = machine.hub.watched_move(CUT).await.unwrap().unwrap();
    assert_eq!(seen.body.state, state);
    assert_eq!(
        machine.hub.move_position(&seen.body).await.unwrap(),
        position
    );
}

/// The driver is waiting at `step`: it neither moved on nor recorded a hold.
fn assert_waiting(machine: &ArchiveMachine, step: MoveStep) {
    let row = machine.row(CUT);
    assert_eq!((row.step, &row.hold), (step, &None));
    for side in ["_receiver", "_source"] {
        assert!(row.plan[side]["contract_violation"].is_null(), "{row:?}");
    }
}

fn assert_conflict(machine: &ArchiveMachine, step: MoveStep) {
    let row = machine.row(CUT);
    assert_eq!(row.step, step);
    assert_eq!(row.hold.unwrap()["code"], "move_state_conflict");
    assert_eq!(
        row.plan["_receiver"]["contract_violation"]["op"],
        "hub.move"
    );
}

fn set_step(machine: &ArchiveMachine, step: MoveStep) {
    let mut row = machine.row(CUT);
    row.step = step;
    machine
        .machine
        .store()
        .checkpoint_agent_move(&row, false)
        .unwrap();
}

fn hold_delivery(
    world: &World,
    machine: &ArchiveMachine,
    revision: u64,
) -> (oneshot::Receiver<()>, Resume) {
    world
        .broker
        .move_delivery
        .hold(&move_gate(machine.box_id, revision))
}

/// The receiver wrote `Staged`, but its watch still shows `Published`.
async fn staged_behind_watch() -> (World, ArchiveMachine, ArchiveMachine, Resume) {
    let (world, source, receiver) = ReapedMove::pick_up().await;
    receiver.drive_to(CUT, MoveStep::Imported).await;
    receiver.residence_caught_up().await;
    let staged = world.broker.head() as u64 + 1;
    let (blocked, resume) = hold_delivery(&world, &receiver, staged);
    tick(&receiver).await;
    assert_eq!(receiver.row(CUT).step, MoveStep::Staged);
    assert_eq!(world.broker.head() as u64, staged);
    hang_guard("staged delivery", blocked).await.unwrap();
    assert_watch_shows(&receiver, State::Published, MovePosition::Source).await;
    (world, source, receiver, resume)
}

/// The source then handed over the residence. The receiver's watch delivered
/// the new residence while still showing the move as `Published`.
async fn handed_behind_watch() -> (World, ArchiveMachine, ArchiveMachine, Resume) {
    let (world, source, receiver, resume) = staged_behind_watch().await;
    let staged = world.broker.head() as u64;
    source.tick(CUT).await;
    let handed = world.broker.head() as u64;
    assert_eq!(handed, staged + 3, "handing, residence, handed");
    let (blocked, resume_handed) = hold_delivery(&world, &receiver, handed);
    resume.send(()).unwrap();
    hang_guard("handed delivery", blocked).await.unwrap();
    assert_watch_shows(&receiver, State::Published, MovePosition::Receiver).await;
    (world, source, receiver, resume_handed)
}

#[tokio::test]
async fn move_receiver_staged_waits_while_its_watch_shows_published() {
    let (_world, source, receiver, resume) = staged_behind_watch().await;
    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Staged);

    resume.send(()).unwrap();
    source.drive_to(CUT, MoveStep::Published).await;
    source.tick(CUT).await;
    receiver.drive_to(CUT, MoveStep::Done).await;
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_staged_waits_when_residence_arrives_before_the_move_record() {
    let (_world, source, receiver, resume) = handed_behind_watch().await;
    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Staged);

    resume.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Claimed).await;
    receiver.drive_to(CUT, MoveStep::Done).await;
    source.drive_to(CUT, MoveStep::Released).await;
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_restarted_before_saving_staged_waits_for_the_move_record() {
    let (_world, source, receiver, resume) = handed_behind_watch().await;
    // `Staged` reached the hub, but the computer stopped before saving that step.
    set_step(&receiver, MoveStep::Imported);
    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Imported);

    resume.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Done).await;
    source.drive_to(CUT, MoveStep::Released).await;
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_abort_waits_when_residence_arrives_before_the_move_record() {
    let (_world, source, receiver, resume) = handed_behind_watch().await;
    receiver
        .machine
        .store()
        .request_agent_move_abort(CUT, 700)
        .unwrap();
    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Staged);

    resume.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Aborted).await;
    source.drive_to(CUT, MoveStep::Aborted).await;
    let (_, holder) = source
        .read_watched(AGENT, || source.hub.move_origin(AGENT))
        .await
        .unwrap();
    assert_eq!(holder, A);
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_activated_waits_while_its_watch_shows_handed() {
    let (world, source, receiver) = ReapedMove::pick_up().await;
    receiver.drive_to(CUT, MoveStep::Staged).await;
    source.tick(CUT).await;
    receiver.drive_to(CUT, MoveStep::Claimed).await;
    receiver.residence_caught_up().await;
    let activated = world.broker.head() as u64 + 1;
    let (blocked, resume) = hold_delivery(&world, &receiver, activated);
    tick(&receiver).await;
    assert_eq!(receiver.row(CUT).step, MoveStep::Activated);
    hang_guard("activated delivery", blocked).await.unwrap();
    assert_watch_shows(&receiver, State::Handed, MovePosition::Receiver).await;

    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Activated);
    resume.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Done).await;
    source.drive_to(CUT, MoveStep::Released).await;
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_activated_waits_while_its_watch_shows_handing() {
    let (world, source, receiver) = ReapedMove::pick_up().await;
    receiver.drive_to(CUT, MoveStep::Staged).await;
    let handing = world.broker.head() as u64 + 1;
    let (blocked_send, resume_send) = world.broker.move_send.hold(&move_gate(A, handing));
    let mut handing_over = Box::pin(source.tick(CUT));
    tokio::select! {
        () = &mut handing_over => panic!("the source wrote handed before the gate"),
        result = blocked_send => result.unwrap(),
    }

    // Residence has landed, so the receiver can activate straight from handing.
    receiver.drive_to(CUT, MoveStep::Claimed).await;
    receiver.residence_caught_up().await;
    let activated = world.broker.head() as u64 + 1;
    let (blocked, resume) = hold_delivery(&world, &receiver, activated);
    tick(&receiver).await;
    assert_eq!(receiver.row(CUT).step, MoveStep::Activated);
    hang_guard("activated delivery", blocked).await.unwrap();
    assert_watch_shows(&receiver, State::Handing, MovePosition::Receiver).await;

    tick(&receiver).await;
    assert_waiting(&receiver, MoveStep::Activated);
    resume.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Done).await;
    resume_send.send(()).unwrap();
    handing_over.await;
    source.drive_to(CUT, MoveStep::Released).await;
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_receiver_activated_still_refuses_states_it_cannot_lag_behind() {
    for state in [State::Published, State::Staged, State::Aborted] {
        let (_world, source, receiver) = ReapedMove::pick_up().await;
        if state != State::Published {
            receiver.drive_to(CUT, MoveStep::Staged).await;
        }
        if state == State::Aborted {
            source
                .machine
                .store()
                .request_agent_move_abort(CUT, 700)
                .unwrap();
            source.drive_to(CUT, MoveStep::Aborted).await;
        }
        receiver.residence_caught_up().await;
        set_step(&receiver, MoveStep::Activated);
        assert_watch_shows(&receiver, state, MovePosition::Source).await;
        tick(&receiver).await;
        assert_conflict(&receiver, MoveStep::Activated);
        ArchiveMachine::close_all([source, receiver]).await;
    }
}

#[tokio::test]
async fn move_receiver_staged_still_refuses_a_residence_this_move_did_not_grant() {
    for state in [State::Published, State::Staged] {
        for returned in [false, true] {
            let (world, source, receiver) = ReapedMove::pick_up().await;
            if state == State::Staged {
                receiver.drive_to(CUT, MoveStep::Staged).await;
            } else {
                set_step(&receiver, MoveStep::Staged);
            }
            let mut to = json!({"v":1,"writer":A,"holder":C,"gen":2,"forced":false});
            if returned {
                to["holder"] = json!(B);
                to["cut_id"] = json!(CUT);
            }
            world.broker.put_residence(&world.keys, 1, to).await;
            if returned {
                let revision = world.broker.head() as u64;
                let back = json!({"v":1,"writer":B,"holder":A,"gen":3,"forced":false});
                world
                    .broker
                    .put_agent_residence(&world.keys, AGENT, B, revision, back)
                    .await;
            }
            receiver.residence_caught_up().await;
            let seen = receiver.hub.watched_move(CUT).await.unwrap().unwrap();
            assert_eq!(seen.body.state, state);
            match receiver.hub.move_position(&seen.body).await {
                Ok(position) => assert!(returned && position == MovePosition::Returned),
                Err(error) => assert!(!returned && error.code == "move_state_conflict"),
            }
            tick(&receiver).await;
            assert_conflict(&receiver, MoveStep::Staged);
            ArchiveMachine::close_all([source, receiver]).await;
        }
    }
}

#[tokio::test]
async fn move_source_waits_when_its_watch_lags_behind_its_own_handover() {
    let (world, source, receiver) = ReapedMove::pick_up().await;
    receiver.drive_to(CUT, MoveStep::Staged).await;
    source.residence_caught_up().await;
    let staged = world.broker.head() as u64;
    let (blocked, resume) = hold_delivery(&world, &source, staged + 1);
    tick(&source).await;
    let handed = world.broker.head() as u64;
    assert_eq!(handed, staged + 3, "handing, residence, handed");
    hang_guard("handing delivery", blocked).await.unwrap();
    assert_watch_shows(&source, State::Staged, MovePosition::Source).await;
    tick(&source).await;
    assert_waiting(&source, MoveStep::Published);

    let (blocked, resume_handed) = hold_delivery(&world, &source, handed);
    resume.send(()).unwrap();
    hang_guard("handed delivery", blocked).await.unwrap();
    assert_watch_shows(&source, State::Staged, MovePosition::Receiver).await;
    tick(&source).await;
    assert_waiting(&source, MoveStep::Published);
    assert_eq!(world.broker.head() as u64, handed, "nothing was rewritten");

    resume_handed.send(()).unwrap();
    receiver.drive_to(CUT, MoveStep::Done).await;
    source.drive_to(CUT, MoveStep::Released).await;
    ArchiveMachine::close_all([source, receiver]).await;
}
